from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator

start_date = datetime(2025, 10, 11)

default_args = {
    'owner': 'train',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}

def check_hour():

    return 'even_hour'

with DAG('09_branch_python_dag', default_args=default_args, schedule='*/5 * * * *', catchup=False) as dag:
    start_task = EmptyOperator(task_id='start_task')

    branch_op = BranchPythonOperator(task_id='branch_op', python_callable=check_hour)

    even_hour = EmptyOperator(task_id='even_hour')

    odd_hour = EmptyOperator(task_id='odd_hour')

    none_hour = EmptyOperator(task_id='none_hour')



    final_task = EmptyOperator(task_id='final_task', trigger_rule='none_failed_min_one_success')
    # 

    start_task >> branch_op >> [even_hour, odd_hour, none_hour] >> final_task