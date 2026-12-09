# Week 13 — Airflow Homework 1: CSV → PostgreSQL with Hourly Refresh

This pipeline loads the `orders`, `order_items` and `products` CSV files from [retail_db](https://github.com/erkansirin78/datasets/tree/master/retail_db) into PostgreSQL every hour. The serving view provides order, order-line and product information in a single query. The source status is at order level, not an independent delivery or payment status for each product.

## 1. PostgreSQL preparation

The existing Week 12 PostgreSQL environment is reused. The following are the lab setup commands used as the reference for the existing database and role; verify them against your original terminal history before submission. The password is redacted for repository safety.

```bash
docker compose exec postgres psql -U airflow -d postgres
```

```sql
CREATE DATABASE traindb;
CREATE USER train WITH ENCRYPTED PASSWORD '<LAB_PASSWORD>';
GRANT ALL PRIVILEGES ON DATABASE traindb TO train;
\c traindb
GRANT ALL PRIVILEGES ON SCHEMA public TO train;
```

The database and role already existed at homework time; the creation statements do not need to be repeated.

## 2. Airflow connections

`postgresql_conn`: Postgres connection, host `postgres`, port `5432`, database `traindb`, login `train`, password configured privately in Airflow. Successful SQL tasks confirm that the connection is usable.

The existing SSH connection `spark_ssh_conn` targets `spark_client` on port 22 using the lab SSH account `ssh_train`. CSV ingestion runs on that container, rather than consuming the Airflow scheduler environment's processing resources directly.

## 3. DAG source — `airflow_hw1_dag.py`

```python
from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import (
    SQLExecuteQueryOperator
)
from airflow.providers.ssh.operators.ssh import SSHOperator

POSTGRES_CONN_ID = "postgresql_conn"
SSH_CONN_ID = "spark_ssh_conn"
SCRIPT_PATH = "/tmp/load_csv_to_postgres.py"

default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 12, 9, tzinfo=timezone.utc),
    "retries": 1,
    "retry_delay": timedelta(seconds=5),
}

with DAG(
    dag_id="airflow_hw1",
    default_args=default_args,
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["week13", "homework", "postgresql"],
) as dag:

    t1 = SQLExecuteQueryOperator(
        task_id="create_staging_schema",
        conn_id=POSTGRES_CONN_ID,
        sql="CREATE SCHEMA IF NOT EXISTS staging;",
    )

    t2 = SSHOperator(
        task_id="load_orders",
        ssh_conn_id=SSH_CONN_ID,
        command=f"python {SCRIPT_PATH} orders",
        cmd_timeout=600,
        do_xcom_push=False,
    )

    t3 = SSHOperator(
        task_id="load_order_items",
        ssh_conn_id=SSH_CONN_ID,
        command=f"python {SCRIPT_PATH} order_items",
        cmd_timeout=600,
        do_xcom_push=False,
    )

    t4 = SSHOperator(
        task_id="load_products",
        ssh_conn_id=SSH_CONN_ID,
        command=f"python {SCRIPT_PATH} products",
        cmd_timeout=600,
        do_xcom_push=False,
    )

    t5 = SQLExecuteQueryOperator(
        task_id="create_serving_schema",
        conn_id=POSTGRES_CONN_ID,
        sql="CREATE SCHEMA IF NOT EXISTS serving;",
    )

    t6 = SQLExecuteQueryOperator(
        task_id="create_product_status_view",
        conn_id=POSTGRES_CONN_ID,
        sql="""
            CREATE OR REPLACE VIEW
                serving.v_product_status_track AS
            SELECT
                o.order_id,
                o.order_date,
                o.order_customer_id,
                o.order_status,
                oi.order_item_name,
                oi.order_item_quantity,
                oi.order_item_sub_total,
                oi.order_item_product_price,
                p.product_id,
                p.product_category_id,
                p.product_name,
                p.product_description,
                p.product_price,
                p.product_image
            FROM staging.orders AS o
            INNER JOIN staging.order_items AS oi
                ON o.order_id = oi.order_item_order_id
            INNER JOIN staging.products AS p
                ON oi.order_item_product_id = p.product_id;
        """,
    )

    t1 >> t2 >> t3 >> t4 >> t5 >> t6
```

### Helper script — `load_csv_to_postgres.py`

```python
import argparse
import re

import pandas as pd
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.types import Integer, Numeric, Text, DateTime

BASE_URL = (
    "https://raw.githubusercontent.com/"
    "erkansirin78/datasets/master/retail_db"
)
TARGET_SCHEMA = "staging"
PG_CONN_STR = "postgresql+psycopg2://train@postgres:5432/traindb"

TABLE_TYPES = {
    "orders": {
        "order_id": Integer(),
        "order_date": DateTime(),
        "order_customer_id": Integer(),
        "order_status": Text(),
    },
    "order_items": {
        "order_item_name": Integer(),
        "order_item_order_id": Integer(),
        "order_item_product_id": Integer(),
        "order_item_quantity": Integer(),
        "order_item_sub_total": Numeric(12, 2),
        "order_item_product_price": Numeric(12, 2),
    },
    "products": {
        "product_id": Integer(),
        "product_category_id": Integer(),
        "product_name": Text(),
        "product_description": Text(),
        "product_price": Numeric(12, 2),
        "product_image": Text(),
    },
}


def to_snake_case(column_name):
    return re.sub(r"(?<!^)(?=[A-Z])", "_", column_name).lower()


def load_csv_to_postgres(table_name):
    csv_url = f"{BASE_URL}/{table_name}.csv"
    print(f"Reading CSV: {csv_url}")
    df = pd.read_csv(csv_url)
    df.columns = [to_snake_case(col) for col in df.columns]

    if set(df.columns) != set(TABLE_TYPES[table_name]):
        raise ValueError(f"Unexpected columns: {df.columns.tolist()}")
    if df.empty:
        raise ValueError(f"Empty source file: {table_name}")
    if table_name == "orders":
        df["order_date"] = pd.to_datetime(df["order_date"])
    print(f"Extracted rows: {len(df)}")

    engine = create_engine(
        PG_CONN_STR,
        connect_args={"passfile": "/home/ssh_train/.pgpass_hw1"},
    )
    try:
        with engine.begin() as conn:
            if inspect(conn).has_table(table_name, schema=TARGET_SCHEMA):
                conn.execute(text(f"TRUNCATE TABLE {TARGET_SCHEMA}.{table_name}"))
                print("Existing table truncated.")
            df.to_sql(
                name=table_name,
                con=conn,
                schema=TARGET_SCHEMA,
                if_exists="append",
                index=False,
                dtype=TABLE_TYPES[table_name],
                method="multi",
                chunksize=1000,
            )
            row_count = conn.execute(
                text(f"SELECT COUNT(*) FROM {TARGET_SCHEMA}.{table_name}")
            ).scalar_one()
            if row_count != len(df):
                raise ValueError("Row count mismatch.")
        print(f"Target table: {TARGET_SCHEMA}.{table_name}")
        print(f"Loaded rows: {row_count}")
        print("Load completed successfully.")
    finally:
        engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("table_name", choices=["orders", "order_items", "products"])
    args = parser.parse_args()
    load_csv_to_postgres(args.table_name)
```

The DAG is configured in Airflow 3 with `@hourly`, `catchup=False` and `max_active_runs=1`. The helper requires pandas, SQLAlchemy and psycopg2 in `spark_client` and a valid private PostgreSQL passfile with permission `0600`. From `week13`, deploy with:

```bash
docker cp homework/load_csv_to_postgres.py spark_client:/tmp/load_csv_to_postgres.py
cp homework/airflow_hw1_dag.py ../week12/dags/
```

The temporary script and passfile must be restored if the container is recreated; a persistent mount or custom image and managed secrets are preferable for deployment. Unpause the DAG to enable automatic hourly runs. The recorded validation runs were manual; the latest screenshot shows the DAG paused.

## 4. Successful DAG execution

All six task instances succeeded in the initial documented manual run on December 9, 2026 (duration: 1 minute 28 seconds). Five manual DAG runs were completed successfully in total.

![Six successful tasks in Airflow Graph View](screenShots/02-dag-graph-success.png)

The SQL operators create the schemas and view; the three SSH tasks perform ingestion remotely. This separates orchestration from data execution.

## 5. SQL verification

```sql
\dn
\dt staging.*
\dv serving.*
SELECT COUNT(*) FROM serving.v_product_status_track;
SELECT * FROM serving.v_product_status_track LIMIT 5;
```

### Staging tables

| Table | Row count |
|---|---:|
| staging.orders | 68,883 |
| staging.order_items | 172,198 |
| staging.products | 1,345 |

![Staging schemas, tables and counts](screenShots/03-staging-tables.png)

### Serving view count

```text
 count
--------
 172198
(1 row)
```

![Serving view and row count](screenShots/04-serving-view-count.png)

### First five rows

The screenshot shows the full output of `SELECT * FROM serving.v_product_status_track LIMIT 5;`.

![First five joined rows, all columns](screenShots/05-serving-view-sample.png)

Selected columns transcribed from the displayed sample:

| order_id | order_item_name | product_id | order_item_quantity | order_status | order_item_sub_total |
|---:|---:|---:|---:|---|---:|
| 1 | 1 | 957 | 1 | CLOSED | 299.98 |
| 2 | 2 | 1073 | 1 | PENDING_PAYMENT | 199.99 |
| 2 | 3 | 502 | 5 | PENDING_PAYMENT | 250.00 |
| 2 | 4 | 403 | 1 | PENDING_PAYMENT | 129.99 |
| 4 | 5 | 897 | 2 | CLOSED | 49.98 |

The view's grain is one row per order line. A normal SQL view reads the current staging tables when queried. `LIMIT` without `ORDER BY` does not guarantee row order.

```sql
SELECT order_id, product_id, product_name, order_item_quantity,
       order_status, order_item_sub_total
FROM serving.v_product_status_track
ORDER BY order_id
LIMIT 5;
```

![Business-facing query result](screenShots/06-business-query-result.png)

## 6. Additional validation — idempotency

The loader uses `TRUNCATE + INSERT` in a single transaction for each table rather than dropping and recreating tables. This preserves view dependencies and avoids repeated appends.

The DAG was executed five times on December 9, 2026. All five runs and all 30 task instances succeeded. The fifth run completed in 2 minutes 38 seconds, with each of its six tasks succeeding on the first attempt. The following SQL validation was performed after the fifth run.

| Table / view | Initial count | After run 5 | Duplicate/null key count |
|---|---:|---:|---:|
| staging.orders | 68,883 | 68,883 | 0 |
| staging.order_items | 172,198 | 172,198 | 0 |
| staging.products | 1,345 | 1,345 | 0 |
| serving.v_product_status_track | 172,198 | 172,198 | 0 |

### Row count comparison

```sql
SELECT 'staging.orders' AS table_name, COUNT(*) AS row_count
FROM staging.orders
UNION ALL
SELECT 'staging.order_items', COUNT(*) FROM staging.order_items
UNION ALL
SELECT 'staging.products', COUNT(*) FROM staging.products
UNION ALL
SELECT 'serving.v_product_status_track', COUNT(*)
FROM serving.v_product_status_track
ORDER BY table_name;
```

### Key uniqueness check

```sql
SELECT 'orders' AS table_name,
       COUNT(*) - COUNT(DISTINCT order_id) AS duplicate_count
FROM staging.orders
UNION ALL
SELECT 'order_items', COUNT(*) - COUNT(DISTINCT order_item_name)
FROM staging.order_items
UNION ALL
SELECT 'products', COUNT(*) - COUNT(DISTINCT product_id)
FROM staging.products
UNION ALL
SELECT 'serving_view', COUNT(*) - COUNT(DISTINCT order_item_name)
FROM serving.v_product_status_track;
```

![Repeat row counts and key uniqueness](screenShots/07-idempotency-check.png)

![Five successful DAG runs in Airflow Grid View](screenShots/08-dag-rerun-success.png)

**Result:** All four row counts were unchanged between the initial and final SQL checks. The duplicate/null key metric was zero for all four relations after run 5. The five successful runs and final validation support the effectiveness of the full-refresh strategy. This does not establish that every non-key value was identical across all runs; no full-content comparison was performed.

Each table refresh is transactional, but the three-table refresh is not atomic as a group; production systems may require snapshot-based publication for consistent reads during refresh.

## 7. Grading checklist

- [x] `traindb` and `train` are available; the DAG can create schemas and relations.
- [x] `postgresql_conn` works, as evidenced by successful SQL tasks.
- [x] Six tasks connected sequentially (`t1 >> t2 >> t3 >> t4 >> t5 >> t6`).
- [x] All three CSVs loaded into the `staging` schema.
- [x] `serving.v_product_status_track` exists and returns 172,198 rows.
- [x] DAG configured with `schedule="@hourly"` and `catchup=False`.
- [x] Five successful manual end-to-end DAG runs documented.
- [x] Additional repeatability checks: stable initial/final counts and zero duplicate/null keys.

Automatic hourly execution requires an unpaused DAG and was not independently verified by these manual runs.
