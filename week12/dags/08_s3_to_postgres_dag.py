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

with DAG('08-s3_to_postgresldb', default_args=default_args, schedule='@once', catchup=False) as dag:
    from_github_to_s3 = SSHOperator(
            task_id="from_github_to_s3",
            command="python /tmp/load_df_to_s3.py",
            ssh_conn_id='spark_ssh_conn')

    from_s3_to_db = SSHOperator(
            task_id="from_s3_to_db",
            command="python /tmp/read_s3_to_postgresqldb.py",
            ssh_conn_id='spark_ssh_conn')

    from_github_to_s3 >> from_s3_to_db