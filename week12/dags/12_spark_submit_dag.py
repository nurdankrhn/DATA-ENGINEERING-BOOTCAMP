from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator

start_date = datetime(2025, 10, 11)

default_args = {
    'owner': 'airflow',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}

with DAG('spark_submit_dag', default_args=default_args, schedule='*/5 * * * *', catchup=False) as dag:
    t1 = SSHOperator(
        task_id="task1",
        command="/opt/spark/bin/spark-submit /dataops/spark_example.py",
        conn_timeout=300, cmd_timeout=300,
        ssh_conn_id='spark_ssh_conn')