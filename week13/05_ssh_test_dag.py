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

with DAG('ssh_hook_dag', default_args=default_args, schedule='*/5 * * * *', catchup=False) as dag:
    t1 = SSHOperator(
        task_id="hello_task",
        command="echo 'Hello!!! Airflow did this via SSH.' > /tmp/airflow.log",
        ssh_conn_id='spark_ssh_conn')

    t2 = SSHOperator(
        task_id='download_file',
        command="curl -o /tmp/Advertising.csv https://raw.githubusercontent.com/erkansirin78/datasets/master/Advertising.csv",
        ssh_conn_id='spark_ssh_conn')

    t3 = SSHOperator(
        task_id='cp_file',
        command="mkdir -p /home/ssh_train/airflow_example; cp /tmp/Advertising.csv /home/ssh_train/airflow_example",
        ssh_conn_id='spark_ssh_conn')

    t1 >> t2 >> t3