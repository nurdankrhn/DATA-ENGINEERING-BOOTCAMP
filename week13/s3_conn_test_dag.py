from airflow.sdk import DAG, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

with DAG(dag_id="rustfs_conn_test", schedule=None):
    @task
    def list_buckets():
        print(S3Hook(aws_conn_id="rustfs_conn").get_conn().list_buckets()["Buckets"])
    list_buckets()