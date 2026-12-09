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

    # Task 1: Create staging schema
    t1 = SQLExecuteQueryOperator(
        task_id="create_staging_schema",
        conn_id=POSTGRES_CONN_ID,
        sql="CREATE SCHEMA IF NOT EXISTS staging;",
    )

    # Task 2: Load orders.csv
    t2 = SSHOperator(
        task_id="load_orders",
        ssh_conn_id=SSH_CONN_ID,
        command=f"python {SCRIPT_PATH} orders",
        cmd_timeout=600,
        do_xcom_push=False,
    )

    # Task 3: Load order_items.csv
    t3 = SSHOperator(
        task_id="load_order_items",
        ssh_conn_id=SSH_CONN_ID,
        command=f"python {SCRIPT_PATH} order_items",
        cmd_timeout=600,
        do_xcom_push=False,
    )

    # Task 4: Load products.csv
    t4 = SSHOperator(
        task_id="load_products",
        ssh_conn_id=SSH_CONN_ID,
        command=f"python {SCRIPT_PATH} products",
        cmd_timeout=600,
        do_xcom_push=False,
    )

    # Task 5: Create serving schema
    t5 = SQLExecuteQueryOperator(
        task_id="create_serving_schema",
        conn_id=POSTGRES_CONN_ID,
        sql="CREATE SCHEMA IF NOT EXISTS serving;",
    )

    # Task 6: Create serving view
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

    # Task dependencies
    t1 >> t2 >> t3 >> t4 >> t5 >> t6