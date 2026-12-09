from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

start_date = datetime(2025, 10, 11)

default_args = {
    'owner': 'airflow',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}

with DAG(dag_id="docker-example", schedule="@once", default_args=default_args, catchup=False) as dag:
    t1 = EmptyOperator(task_id='t1')

    t2 = DockerOperator(
        task_id='t2',
        image='python:3.12-slim',
        mounts=[
            # source is a path on the HOST, because the container is started by the host docker daemon
            Mount(source="/opt/airflow_directory/", target="/tmp/datasets", type="bind"),
        ],
        # DockerOperator runs the command without a shell, so wrap it in sh -c for the pipe to work
        command=['/bin/sh', '-c', 'cat /tmp/datasets/iris.csv | grep Iris-versicolor; sleep 30'],
        network_mode='bridge',
        mem_limit='512m',
        container_name='docker-airflow-example',
        docker_url='unix://var/run/docker.sock',  # the host socket mounted in docker-compose.yaml
        mount_tmp_dir=False,
        auto_remove='success',
    )
    t1 >> t2