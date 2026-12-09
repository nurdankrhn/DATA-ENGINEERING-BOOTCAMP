from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

start_date = datetime(2026, 11, 30)

POSTGRES_CONN_ID = 'postgresql_conn'

default_args = {
    'owner': 'airflow',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}

with DAG('04-sql_operator_dag', default_args=default_args, schedule='@once', catchup=False) as dag:
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id=POSTGRES_CONN_ID,
        sql="""create table if not exists
        public.books(id SERIAL PRIMARY KEY,
        name varchar(255));"""
    )

    insert_books = SQLExecuteQueryOperator(
        task_id="insert_books",
        conn_id=POSTGRES_CONN_ID,
        sql="""insert into public.books(name)
        VALUES ('Kiralık Konak'), ('Bir Ölünün Defteri'), ('Aşk-ı Memnu');"""
    )

    # Fetch all the books; the result is pushed to XCom
    fetch_books = SQLExecuteQueryOperator(
        task_id="fetch_books",
        conn_id=POSTGRES_CONN_ID,
        sql="SELECT * FROM public.books;",
        return_last=True,
    )

    create_upper_table = SQLExecuteQueryOperator(
        task_id="create_upper_table",
        conn_id=POSTGRES_CONN_ID,
        sql="""DROP TABLE IF EXISTS public.books_upper; 
            CREATE TABLE IF NOT EXISTS books_upper AS
            SELECT id, UPPER(name) AS name FROM public.books;"""
    )

    create_table >> insert_books >> fetch_books >> create_upper_table