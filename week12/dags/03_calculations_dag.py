from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from my_functions import toplama


start_date = datetime(2026, 11, 30)

default_args = {
    'owner': 'airflow',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}


with DAG('calculations', default_args=default_args, schedule='*/5 * * * *', catchup=False) as dag:
    t1 = PythonOperator(task_id='add', python_callable=toplama, op_kwargs={'x': 20, 'y': 30})