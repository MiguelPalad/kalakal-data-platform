"""
Task 4 — Kalakal Retail daily orchestration.

Trigger with DAG run configuration:
{"business_date": "2026-10-03"}

This DAG deliberately uses the existing Task 2 ingestion entry points and
Task 3 idempotent dimension/fact SQL. The landing directory is mounted
read-only at /opt/airflow/data/landing by docker-compose.yml.
"""
from __future__ import annotations

from datetime import date

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.providers.postgres.hooks.postgres import PostgresHook

LANDING_DIR = "/opt/airflow/data/landing"
SQL_DIR = "/opt/airflow/sql"
WAREHOUSE_CONN_ID = "kalakal_dw"
MANILA = pendulum.timezone("Asia/Manila")


def _business_date(context) -> date:
    dag_run = context.get("dag_run")
    conf = (dag_run.conf or {}) if dag_run else {}
    raw = conf.get("business_date")
    if not raw:
        raise AirflowFailException(
            'Missing dag_run.conf.business_date. Supply {"business_date":"YYYY-MM-DD"}.'
        )
    try:
        return date.fromisoformat(raw)
    except (TypeError, ValueError) as exc:
        raise AirflowFailException("business_date must use YYYY-MM-DD format") from exc


def _run_sql_file(filename: str) -> None:
    from pathlib import Path

    path = Path(SQL_DIR) / filename
    if not path.is_file():
        raise AirflowFailException(f"SQL file not found: {path}")
    sql = path.read_text(encoding="utf-8-sig")
    PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).run(
        sql, autocommit=False, split_statements=True
    )


@dag(
    dag_id="kalakal_task4_daily_pipeline",
    description=(
        "Daily source ingestion, dimensional processing, fact loading, "
        "blocking data-quality checks, and serving-layer refresh."
    ),
    start_date=pendulum.datetime(2025, 1, 1, tz=MANILA),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    default_args={
        "owner": "kalakal-dsa-team",
        "retries": 2,
        "retry_delay": pendulum.duration(minutes=3),
    },
    tags=["kalakal", "task4", "orchestration"],
)
def kalakal_task4_daily_pipeline():

    @task
    def validate_source_files(**context):
        bdate = _business_date(context)
        from pathlib import Path

        yyyy = f"{bdate.year:04d}"
        mm = f"{bdate.month:02d}"
        ds = bdate.isoformat()
        root = Path(LANDING_DIR)

        # POS is the required daily source for this pipeline. Other feeds have
        # different delivery cadences and are handled as optional by the ETL.
        required = root / f"pos/{yyyy}/{mm}/pos_{ds}.csv"
        if not required.is_file():
            raise AirflowFailException(f"Required POS source file is missing: {required}")

        return {"business_date": ds, "pos_source": str(required)}

    @task
    def ingest_reference_data():
        from etl.ingest_stage import ingest_and_stage_reference

        return ingest_and_stage_reference()

    @task
    def ingest_daily_data(_source_check: dict, **context):
        from etl.ingest_stage import ingest_and_stage_daily

        bdate = _business_date(context)
        result = ingest_and_stage_daily(bdate.isoformat())
        if not result or not result.get("files"):
            raise AirflowFailException(
                f"No daily source files were ingested for {bdate.isoformat()}"
            )
        if result.get("rows_in", 0) != (
            result.get("rows_loaded", 0) + result.get("rows_quarantined", 0)
        ):
            raise AirflowFailException(
                f"Source reconciliation failed for {bdate.isoformat()}: {result}"
            )
        return result

    @task
    def load_dimensions(_daily_result: dict, _reference_result):
        _run_sql_file("02_load_dimensions.sql")
        return "Dimension processing completed"

    @task
    def load_facts(_dimension_result: str):
        # Existing SQL uses ON CONFLICT DO UPDATE at the declared fact grains,
        # making repeated full-history loads idempotent.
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
                    GROUP BY receipt_no, line_no, txn_type
                    HAVING COUNT(*) > 1
                ) q
            """,
            "online_duplicate_grain": """
                SELECT COUNT(*) FROM (
                    SELECT order_id, line_no
                    FROM warehouse.fact_online_sales
                    GROUP BY order_id, line_no
                    HAVING COUNT(*) > 1
                ) q
            """,
            "fulfillment_duplicate_grain": """
                SELECT COUNT(*) FROM (
                    SELECT order_id
                    FROM warehouse.fact_order_fulfillment
                    GROUP BY order_id
                    HAVING COUNT(*) > 1
                ) q
            """,
            "inventory_duplicate_grain": """
                SELECT COUNT(*) FROM (
                    SELECT date_key, store_key, product_key
                    FROM warehouse.fact_inventory_snapshot
                    GROUP BY date_key, store_key, product_key
                    HAVING COUNT(*) > 1
                ) q
            """,
            "orphan_pos_dimension_keys": """
                SELECT COUNT(*)
                FROM warehouse.fact_pos_sales f
                LEFT JOIN warehouse.dim_date d ON f.date_key = d.date_key
                LEFT JOIN warehouse.dim_store s ON f.store_key = s.store_key
                LEFT JOIN warehouse.dim_product p ON f.product_key = p.product_key
                WHERE d.date_key IS NULL OR s.store_key IS NULL OR p.product_key IS NULL
            """,
            "orphan_online_dimension_keys": """
                SELECT COUNT(*)
                FROM warehouse.fact_online_sales f
                LEFT JOIN warehouse.dim_date d ON f.date_key = d.date_key
                LEFT JOIN warehouse.dim_store s ON f.store_key = s.store_key
                LEFT JOIN warehouse.dim_product p ON f.product_key = p.product_key
                WHERE d.date_key IS NULL OR s.store_key IS NULL OR p.product_key IS NULL
            """,
        }
        results = {name: int(hook.get_first(sql)[0]) for name, sql in checks.items()}
        failures = {name: count for name, count in results.items() if count != 0}
        if failures:
            raise AirflowFailException(f"Blocking data-quality checks failed: {failures}")
        return results

    @task
    def refresh_serving(_quality_result: dict):
        # The serving objects are initialized once using sql/04_serving_layer.sql.
        # The daily DAG only refreshes the already-created materialized views.
        PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).run(
            "CALL serving.refresh_all()", autocommit=False
        )
        return "Serving materialized views refreshed"

    source_check = validate_source_files()
    reference_result = ingest_reference_data()
    daily_result = ingest_daily_data(source_check)
    dimensions_result = load_dimensions(daily_result, reference_result)
    facts_result = load_facts(dimensions_result)
    quality_result = run_quality_checks(facts_result)
    refresh_serving(quality_result)


kalakal_task4_daily_pipeline()
