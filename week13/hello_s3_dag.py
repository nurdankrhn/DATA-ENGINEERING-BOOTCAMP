from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 10, 11),
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}

# This file is not in the local dags folder. Airflow reads it from the s3://airflow-dags/dags/ prefix.
with DAG('hello_s3_dag', default_args=default_args, schedule='@once', catchup=False) as dag:
    t1 = BashOperator(task_id='hello', bash_command='echo "Hello! This DAG was read from S3."')

    t2 = BashOperator(task_id='where_am_i', bash_command='echo "DAG file: {{ dag.fileloc }}"')

    t1 >> t2