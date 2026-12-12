# Kalakal Retail Data Platform

Containerized retail analytics platform using Apache Airflow 3.4.0 (LocalExecutor), PostgreSQL 16.4, and Metabase v0.50.25.

## Prerequisites

- Docker Desktop with Docker Compose v2+
- 8 GB RAM recommended for Docker; reduce concurrent workloads on machines with less memory
- Git

## Quick start

Run these commands from the repository root. On Windows PowerShell, use `Copy-Item` for the environment file and `docker compose` for the remaining commands.

1. Copy the environment template: `cp .env.example .env`
2. Start the stack: `docker compose up -d --build`
3. Check service status: `docker compose ps`
4. Open Airflow at http://localhost:8080 (default local credentials are in `.env.example`).
5. Trigger `kalakal_task4_daily_pipeline` with DAG Run Configuration, supplying `{"business_date":"2026-10-03"}` (replace with a date whose POS file exists in the landing data).
6. Open Metabase at http://localhost:3000 and connect to the warehouse using host `postgres-dw`, port `5432`, database `kalakal_dw`, and the read-only `bi_reader` account.

PowerShell equivalent for step 1: `Copy-Item .env.example .env`.

## Initialization and data persistence

The warehouse container executes `init-db/*.sql` in filename order when its data volume is first created:

1. `01_init.sql` creates schemas and the read-only BI role.
2. `02_ingestion_ddl.sql` creates raw and staging tables.
3. `03_warehouse_ddl.sql` creates the dimensional warehouse and fact tables (kept in sync with `sql/01_warehouse_ddl.sql`).
4. `04_serving_layer.sql` creates serving views, materialized views, indexes, and the refresh procedure (kept in sync with `sql/04_serving_layer.sql`).

PostgreSQL initialization scripts run only when the warehouse data directory is empty. If the volume already exists from an earlier setup, adding or changing an init script does not run it automatically. For an existing local development database, apply the scripts manually in order from the repository root:

```bash
docker compose exec -T postgres-dw psql -U kalakal_admin -d kalakal_dw -v ON_ERROR_STOP=1 -f /docker-entrypoint-initdb.d/03_warehouse_ddl.sql
docker compose exec -T postgres-dw psql -U kalakal_admin -d kalakal_dw -v ON_ERROR_STOP=1 -f /docker-entrypoint-initdb.d/04_serving_layer.sql
```

Do not run `docker compose down -v` unless you intend to delete the local Airflow, warehouse, and Metabase data volumes.

## Running a pipeline/backfill

The DAG is manually triggered and requires a `business_date` in ISO format (`YYYY-MM-DD`). It checks the corresponding daily POS landing file, runs the existing reference and daily ingestion functions, loads dimensions and facts, executes blocking quality checks, and only then calls `CALL serving.refresh_all();`.

The fact SQL uses `INSERT ... ON CONFLICT DO UPDATE` at the declared fact grains, supporting safe re-runs and historical corrections. A backfill is initiated by triggering the DAG again with the target business date after the relevant source files have been placed in the landing directory. The ingestion functions treat feeds with different delivery cadences as optional.

## Validation and troubleshooting

- Airflow UI: http://localhost:8080
- Metabase UI: http://localhost:3000
- Warehouse PostgreSQL from the host: localhost:${DW_PORT:-5433}
- Airflow and Metabase reach the warehouse internally at `postgres-dw:5432`.
- The Airflow connection ID used by the DAG is `kalakal_dw`, supplied by `AIRFLOW_CONN_KALAKAL_DW` in `.env`.
- If a DAG run fails, inspect task logs in Airflow and container logs with `docker compose logs --tail=100 airflow-scheduler postgres-dw`.

A GitHub commit or static review does not prove an end-to-end run. Record actual DAG run IDs, quality-check output, and serving row counts in the design document after executing the stack locally.

## Repository layout

- `dags/`: Airflow DAG and reusable ingestion code
- `sql/`: canonical warehouse loading, data-quality, reconciliation, and serving SQL
- `init-db/`: first-boot PostgreSQL initialization scripts
- `docs/`: task design and contribution documentation
- `data/landing/`: locally supplied source data (excluded from version control/package)
