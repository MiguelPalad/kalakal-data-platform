"""
Task 4 — Kalakal Airflow orchestration.

Trigger manually with DAG run config:
{"business_date": "2026-10-03"}

The DAG uses the existing Task 2 ingestion functions and Task 3 warehouse SQL.
It intentionally does not modify those files.
"""
from __future__ import annotations

import csv
import hashlib
from datetime import date
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.providers.postgres.hooks.postgres import PostgresHook

DAG_DIR = Path("/opt/airflow/dags")
PROJECT_DIR = Path("/opt/airflow")
LANDING_DIR = Path("/opt/airflow/data/landing")
MANIFEST_PATH = LANDING_DIR / "RELEASE_MANIFEST.csv"
SQL_DIR = Path("/opt/airflow/sql")
WAREHOUSE_CONN_ID = "kalakal_dw"
MANILA = pendulum.timezone("Asia/Manila")


def _business_date(context) -> date:
    conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
    raw = conf.get("business_date")
    if not raw:
        raise AirflowFailException(
            'Missing dag_run.conf.business_date. Example: {"business_date":"2026-10-03"}'
        )
    try:
        return date.fromisoformat(raw)
    except (TypeError, ValueError) as exc:
        raise AirflowFailException("business_date must use YYYY-MM-DD format") from exc


def _manifest_rows() -> dict[str, dict]:
    if not MANIFEST_PATH.is_file():
        raise AirflowFailException(f"Required manifest not found: {MANIFEST_PATH}")
    with MANIFEST_PATH.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    required = {"path", "bytes", "sha256"}
    if not rows or not required.issubset(rows[0].keys()):
        raise AirflowFailException("RELEASE_MANIFEST.csv must contain path, bytes, sha256")
    return {row["path"].replace("\\", "/"): row for row in rows}


def _validate_manifest_files(business_date: date) -> list[str]:
    rows = _manifest_rows()
    y, m, d = business_date.strftime("%Y"), business_date.strftime("%m"), business_date.strftime("%d")
    candidates = [
        f"pos/{y}/{m}/pos_{business_date.isoformat()}.csv",
        f"ecom/orders/{y}/{m}/orders_{business_date.isoformat()}.json",
        f"ecom/delivery_events/{y}/{m}/delivery_events_{business_date.isoformat()}.parquet",
        f"master/customers/{y}/customers_{business_date.isoformat()}.csv",
    ]
    optional = [
        f"inventory/{y}/inventory_{business_date.isoformat()}.parquet",
        f"master/products/products_{business_date.isoformat()}.xlsx",
        f"master/stores/stores_{business_date.isoformat()}.xlsx",
    ]
    expected = [p for p in candidates + optional if p in rows]
    absent_from_manifest = [p for p in candidates if p not in rows]
    if absent_from_manifest:
        raise AirflowFailException(
            "Daily source path(s) missing from RELEASE_MANIFEST.csv: "
            + ", ".join(absent_from_manifest)
        )
    for rel in expected:
        path = LANDING_DIR / rel
        if not path.is_file():
            raise AirflowFailException(f"Manifest-listed source file is missing: {rel}")
        entry = rows[rel]
        actual_size = path.stat().st_size
        if int(entry["bytes"]) != actual_size:
            raise AirflowFailException(
                f"File size mismatch for {rel}: manifest={entry['bytes']}, actual={actual_size}"
            )
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
        if digest.hexdigest().lower() != entry["sha256"].strip().lower():
            raise AirflowFailException(f"SHA-256 mismatch for {rel}")
    return expected


def _run_sql_file(filename: str) -> None:
    path = SQL_DIR / filename
    if not path.is_file():
        raise AirflowFailException(f"SQL file not found: {path}")
    sql = path.read_text(encoding="utf-8")
    PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).run(sql, autocommit=False, split_statements=True)


@dag(
    dag_id="kalakal_task4_daily_pipeline",
    description="Manifest-validated daily ingestion, dimensional processing, fact loading, DQ, and serving refresh.",
    start_date=pendulum.datetime(2025, 1, 1, tz=MANILA),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    default_args={"owner": "kalakal-dsa-team", "retries": 2, "retry_delay": pendulum.duration(minutes=3)},
    tags=["kalakal", "task4", "orchestration"],
)
def kalakal_task4_daily_pipeline():

    @task
    def validate_source_files(**context):
        bdate = _business_date(context)
        files = _validate_manifest_files(bdate)
        return {"business_date": bdate.isoformat(), "validated_files": files}

    @task
    def ingest_reference_data():
        from etl.ingest_stage import ingest_and_stage_reference
        return ingest_and_stage_reference()

    @task
    def ingest_daily_data(validation_result: dict, **context):
        from etl.ingest_stage import ingest_and_stage_daily
        bdate = _business_date(context)
        result = ingest_and_stage_daily(bdate.isoformat())
        if not isinstance(result, dict):
            raise AirflowFailException("Daily ingestion returned an unexpected result")
        result["preflight_files"] = validation_result["validated_files"]
        return result

    @task
    def load_dimensions(_daily_result: dict, _reference_result):
        _run_sql_file("02_load_dimensions.sql")
        return "Dimension processing completed"

    @task
    def reconcile_target_date(_dimension_result: str, **context):
        bdate = _business_date(context)
        hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
        statements = [
            ("DELETE FROM warehouse.fact_pos_sales WHERE date_key = TO_CHAR(%s::date, 'YYYYMMDD')::int", (bdate,)),
            ("DELETE FROM warehouse.fact_online_sales WHERE date_key = TO_CHAR(%s::date, 'YYYYMMDD')::int", (bdate,)),
            ("DELETE FROM warehouse.fact_order_fulfillment WHERE order_date_key = TO_CHAR(%s::date, 'YYYYMMDD')::int", (bdate,)),
            ("DELETE FROM warehouse.fact_inventory_snapshot WHERE date_key = TO_CHAR(%s::date, 'YYYYMMDD')::int", (bdate,)),
        ]
        for statement, parameters in statements:
            hook.run(statement, parameters=parameters, autocommit=False)
        return bdate.isoformat()

    @task
    def load_facts(_reconciled_date: str):
        _run_sql_file("03_load_facts.sql")
        return "Fact loading completed"

    @task
    def run_quality_checks(_fact_result: str):
        hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
        checks = {
            "pos_duplicate_grain": """
                SELECT COUNT(*) FROM (
                    SELECT receipt_no, line_no, txn_type
                    FROM warehouse.fact_pos_sales
                    GROUP BY 1,2,3 HAVING COUNT(*) > 1
                ) q
            """,
            "online_duplicate_grain": """
                SELECT COUNT(*) FROM (
                    SELECT order_id, line_no
                    FROM warehouse.fact_online_sales
                    GROUP BY 1,2 HAVING COUNT(*) > 1
                ) q
            """,
            "fulfillment_duplicate_grain": """
                SELECT COUNT(*) FROM (
                    SELECT order_id FROM warehouse.fact_order_fulfillment
                    GROUP BY 1 HAVING COUNT(*) > 1
                ) q
            """,
            "null_fact_foreign_keys": """
                SELECT
                  (SELECT COUNT(*) FROM warehouse.fact_pos_sales
                    WHERE date_key IS NULL OR store_key IS NULL OR product_key IS NULL) +
                  (SELECT COUNT(*) FROM warehouse.fact_online_sales
                    WHERE date_key IS NULL OR store_key IS NULL OR product_key IS NULL) +
                  (SELECT COUNT(*) FROM warehouse.fact_order_fulfillment
                    WHERE order_date_key IS NULL OR store_key IS NULL) +
                  (SELECT COUNT(*) FROM warehouse.fact_inventory_snapshot
                    WHERE date_key IS NULL OR store_key IS NULL OR product_key IS NULL)
            """,
        }
        results = {name: hook.get_first(sql)[0] for name, sql in checks.items()}
        failures = {name: value for name, value in results.items() if value != 0}
        if failures:
            raise AirflowFailException(f"Data quality checks failed: {failures}")
        return results

    @task
    def refresh_serving(_quality_result: dict):
        # Task 6 creates the serving objects during database initialization.
        # Daily orchestration only refreshes the materialized aggregates.
        PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).run(
            "CALL serving.refresh_all()", autocommit=False
        )
        return "Serving materialized views refreshed"

    validated = validate_source_files()
    reference = ingest_reference_data()
    daily = ingest_daily_data(validated)
    dimensions = load_dimensions(daily, reference)
    reconciled = reconcile_target_date(dimensions)
    facts = load_facts(reconciled)
    quality = run_quality_checks(facts)
    refresh_serving(quality)


kalakal_task4_daily_pipeline()
