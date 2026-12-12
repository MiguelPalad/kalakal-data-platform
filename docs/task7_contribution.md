# Task 7 – Design Document Contribution Notes

This file records the Task 4/5 and Task 6 integration contribution for inclusion in the team's consolidated design document. It is not, by itself, the complete Task 7 submission.

## Task 4 – Airflow Orchestration

The DAG `kalakal_task4_daily_pipeline` is manually triggered with a run configuration containing `business_date` in ISO format. Its dependency sequence is:

`validate_source_files` → `ingest_daily_data` and `ingest_reference_data` → `load_dimensions` → `load_facts` → `run_quality_checks` → `refresh_serving`.

The required daily POS landing file is checked before ingestion. The DAG calls the existing Task 2 ingestion entry points, then executes the Task 3 dimension and fact SQL through the `kalakal_dw` Airflow connection. Retries are configured at the DAG level; concurrent DAG runs are limited to one. Backfills are initiated by manually triggering a run for the target business date after its source file is available. The fact-loading SQL uses `ON CONFLICT DO UPDATE` at its declared fact grains to support repeatable loads and historical corrections.

The serving refresh is downstream of the blocking quality task and executes `CALL serving.refresh_all();`. The serving schema objects are initialized during first database bootstrap using ordered scripts in `init-db/`; for an existing database volume, the new initialization scripts must be applied manually as described in the README.

## Task 5 – Data Quality and Reconciliation

The current DAG includes blocking checks for duplicate fact grains in POS, online sales, fulfillment, and inventory, plus orphan date/store/product keys in POS and online facts. Any non-zero result fails the quality task and prevents the serving refresh.

The Task 2 ingestion result is also checked for row accounting: `rows_in = rows_loaded + rows_quarantined`. This verifies ingestion disposition totals; it is not a source-to-fact monetary reconciliation.

Previously recorded local evidence for business date 2026-10-03 reports 17,889 staging POS rows and 17,889 fact POS rows, with matching net sales totals of ₱2,070,206.50. The recorded exception count was 4,326 and the audit status was `SUCCESS_WITH_EXCEPTIONS`. Treat these as historical execution evidence supplied by the project team, not as results freshly reproduced by this branch. Unknown dimension members mapped to the sentinel key `-1` are intentional and should be monitored separately from true orphan foreign keys.

Before final submission, attach the actual current-run output for row counts, monetary totals, duplicate checks, referential-integrity checks, exception counts, and audit status. Do not describe a run as fully clean when quarantined or unknown-member exceptions remain.

## Task 6 Integration

The Task 6 serving-layer SQL is retained at `sql/04_serving_layer.sql` and copied to `init-db/04_serving_layer.sql` so a fresh PostgreSQL volume initializes it after the warehouse DDL. The refresh procedure is called only after fact loading and blocking quality checks pass. For existing volumes, initialization is a one-time manual deployment step; the daily DAG does not recreate serving objects.

## Validation limitations

Repository changes have been committed, and the source files have been statically inspected for integration order and referenced interfaces. The Docker stack, PostgreSQL scripts, Airflow DAG, and Metabase connection have not been executed in the user's local environment as part of this repository update. Runtime validation, live database ERD, final dashboard questions/answers, and screenshots/results must be completed by the team before claiming the full Task 7 deliverable is complete.

## Contribution statement

This contribution covers the Task 4 DAG and its integration with the existing ingestion and warehouse SQL, Task 5 blocking quality checks and reconciliation documentation, and deployment coordination for the Task 6 serving refresh. The consolidated team document must still name every member and accurately identify each member's implementation work.
