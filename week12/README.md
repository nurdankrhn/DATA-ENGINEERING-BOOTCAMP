# Week 12 — Data Warehouse Modeling & Apache Airflow

## Overview

This week focuses on designing operational and analytical data models, preserving historical changes in a data warehouse, and introducing workflow orchestration with Apache Airflow.

## Topics Covered

- OLTP vs. OLAP, normalization (1NF–3NF) and denormalization
- Conceptual, logical and physical data modeling; ER diagrams and cardinality
- Data warehouses, staging, ODS and data marts
- Dimensional modeling: fact tables, dimensions, grain, star and snowflake schemas
- Natural and surrogate keys; Slowly Changing Dimensions (Types 1, 2 and 3)
- Initial and incremental ETL, reconciliation and idempotency
- Apache Airflow 3: DAGs, tasks, operators, scheduling, retries, DAG bundles and core architecture
- Docker-based Airflow setup and a BashOperator workflow for downloading and checking a CSV file

## Homework — EV Charging App Data Modeling

The assignment implements an end-to-end operational and analytical data model for an electric vehicle charging application using PostgreSQL 16, drawDB, DBeaver and Docker Compose.

The operational schema (`ev`) contains 11 tables. The warehouse schema (`ev_dwh`) contains one charging-session fact table and seven dimensions. Both schemas share a database for the exercise. The station dimension uses SCD Type 2 to preserve historical tariffs and network information.

### Results

| Metric | Initial load | After SCD Type 2 demonstration |
|---|---:|---:|
| Charging sessions | 2,234 | 2,235 |
| Energy (kWh) | 65,728.992 | 65,748.992 |
| Total cost (TRY) | 638,720.35 | 638,948.35 |
| Revenue (TRY) | 600,354.03 | 600,582.03 |
| Station dimension rows | 12 | 13 |

All reconciliation differences were zero. The tariff change from 9.90 to 11.40 TRY/kWh preserved 204 existing sessions under the original station surrogate key and assigned the new session to the new key. The ETL replay reconciliation also returned unchanged totals.

### Analytical Reports

The homework includes six SQL reports: monthly network performance, busiest hours, connector usage, station revenue, weekday/weekend usage and payment failure rates. Five report outputs were cross-checked against DBeaver screenshots. The student confirmed replacing the payment-failure screenshot with the correct report output; the reference values are included in the detailed solution.

See the [detailed homework solution](homework/ev_charging_solution.md) and its `screenShots/` references for SQL scripts, diagrams and validation results.

### Reproduction

From the `homework` directory, place the original CSV files in `data/` and start its Docker Compose environment:

```bash
docker compose up -d
```

Connect to `ev_charging` on `localhost:5434` with the Compose credentials. On a fresh database, run the scripts in order:

1. `ev_oltp_ddl.sql`
2. `ev_oltp_load.sql`
3. `ev_oltp_checks.sql`
4. `ev_dwh_ddl.sql`
5. `ev_dwh_etl.sql`
6. `ev_dwh_checks.sql`
7. `ev_dwh_scd2_demo.sql` (once only)
8. `ev_dwh_checks.sql`
9. `ev_dwh_analytics.sql`

Run the warehouse procedure again without modifying the source to test replay, then repeat the checks. Do not rerun the initial CSV load or the source-change demonstration on an already populated database.
