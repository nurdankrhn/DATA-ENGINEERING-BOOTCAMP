from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.smtp.operators.smtp import EmailOperator

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 10, 11),
}

with DAG(dag_id="airflow_email_notification", schedule="@once", default_args=default_args, catchup=False) as dag:

    echo_1 = BashOperator(
        task_id='echo_1',
        bash_command="echo 'Sending email!'"
    )

    sending_email = EmailOperator(
        task_id='sending_email',
        conn_id='smtp_default',
        to='nurdankarahan001@gmail.com',
        subject='Airflow Alert!!!',
        html_content="""<h1>Testing Email using Airflow 3</h1>""",
    )

    echo_2 = BashOperator(
        task_id='echo_2',
        bash_command="echo 'Email sent.'"
    )

    echo_1 >> sending_email >> echo_2