# Week 13 — Advanced Orchestration & Pipeline Patterns with Apache Airflow

This week focuses on Apache Airflow 3 for orchestrating heterogeneous workloads, managing task dependencies, executing jobs remotely, and building repeatable data pipelines. The Docker Compose environment from [Week 12](../week12/) is reused for the hands-on exercises.

## Topics covered

- Airflow 3 architecture: API server, scheduler, DAG processor, triggerer and metadata database.
- DAGs, operators, tasks, task instances, scheduling, retries and dependencies.
- Python functions with `PythonOperator` and SQL execution with `SQLExecuteQueryOperator`.
- PostgreSQL, SSH, SMTP and S3-compatible connections; hooks and XCom concepts.
- Remote execution on `spark_client` with `SSHOperator`.
- GitHub → RustFS (S3-compatible object storage) → PostgreSQL ingestion using Python, pandas, boto3 and SQLAlchemy.
- Conditional workflows with `BranchPythonOperator` and trigger rules.
- Email notifications with the SMTP `EmailOperator`.
- Containerized tasks with `DockerOperator` and the host Docker socket.
- Spark application orchestration via SSH and `spark-submit`.
- S3-backed DAG bundles; asset-based scheduling is also covered in the reference notes.
- Full-refresh ingestion, layered data serving and idempotency validation.

## Environment

| Component | Purpose |
|---|---|
| Apache Airflow 3 | Scheduling, orchestration and task monitoring |
| PostgreSQL 16 | `airflow` metadata database and `traindb` for lab data |
| `spark_client` | Remote Python execution and Spark application submission |
| RustFS | S3-compatible object storage |
| Docker Compose / LocalExecutor | Local lab infrastructure |
| Python, pandas, SQLAlchemy, psycopg2, boto3 | Data ingestion and integrations |

The lab uses two databases in the same PostgreSQL instance. In production, separating the orchestration metadata database from analytical workloads into independently managed instances provides better resource and failure isolation.

## Hands-on exercises

| File | Description |
|---|---|
| `03_calculations_dag.py` | Run Python calculation functions with `PythonOperator`. |
| `04_postgresql_dag.py` | Create, insert, query and transform book records in PostgreSQL. |
| `05_ssh_test_dag.py` | Execute commands remotely on `spark_client` using SSH. |
| `08_s3_to_postgres_dag.py` | Orchestrate GitHub → RustFS → PostgreSQL data ingestion. |
| `09_branch_python_dag.py` | Select a workflow branch based on the current hour. |
| `10_send_email_dag.py` | Send a test email through an SMTP connection. |
| `11_docker_operator_dag.py` | Start a separate container to read the Iris CSV file. |
| `12_spark_submit_dag.py` | Submit a Spark application remotely and monitor its logs. |
| `hello_s3_dag.py` | Demonstrate reading DAG definitions from an S3-backed bundle. |
| `load_df_to_s3.py`, `read_s3_to_postgresqldb.py` | Python scripts for remote data transfer. |
| `scripts/spark_example.py` | Spark application used in the submission example. |

### 1. PostgreSQL and data ingestion

The SQL example creates and queries a books table and transforms book names to uppercase. A separate ingestion example transfers a CSV from GitHub to RustFS and then loads it into PostgreSQL through remote Python scripts. The resulting `churn_modelling` table contains **10,000 rows**.

![PostgreSQL data validation](screenShots/postgresql-data-validation.png)

### 2. Email notifications

An SMTP connection and `EmailOperator` were used to send a test email successfully. This is a building block for operational notifications and pipeline alerts.

![Airflow email notification](screenShots/airflow-email-notification.png)

### 3. Containerized execution

`DockerOperator` starts a separate `python:3.12-slim` container on the host Docker Engine. In the lab, the container reads an Iris CSV file mounted from the host and exposes its output in Airflow task logs.

```yaml
volumes:
  - /var/run/docker.sock:/var/run/docker.sock
group_add:
  - "${DOCKER_GID:-0}"
```

The socket bind mount enables access to the host Docker daemon. This grants substantial host privileges and should be carefully controlled in production.

![Successful DockerOperator execution](screenShots/docker-operator-success.png)

### 4. Spark orchestration

Airflow uses `SSHOperator` to execute `spark-submit` on `spark_client`. Spark performs the computation, while Airflow coordinates execution and captures remote output.

```bash
/opt/spark/bin/spark-submit /dataops/spark_example.py
```

![Spark application output in Airflow](screenShots/spark-submit-ssh-operator.png)

## Architecture lesson: orchestration vs. execution

Airflow is a workflow orchestrator, not a dedicated distributed data processing engine. Lightweight Python tasks are appropriate, but running many resource-intensive Python tasks under LocalExecutor can compete with the scheduler's CPU, memory and network resources. Tasks run in separate processes, not inside the scheduler's main process.

Remote execution and containerized execution allow workloads to run in environments with their own dependencies and resource controls. KubernetesExecutor can run each task instance in a separate pod, while KubernetesPodOperator explicitly launches a pod for a workload. These approaches improve isolation but still require appropriate resource requests, limits and cluster capacity.

```mermaid
flowchart LR
    A[Airflow] -->|SSHOperator| B[spark_client]
    A -->|SQLExecuteQueryOperator| P[PostgreSQL]
    A -->|DockerOperator| D[Task container]
    B -->|Data ingestion| S[RustFS / S3]
    S -->|Read by remote script| B
    B -->|Load| P
```

## Running the lab

From the repository root, reuse the Week 12 environment:

```bash
cd week12
docker compose up -d
docker compose ps
```

Open [Airflow UI](http://localhost:8080). Deploy the required DAGs into the configured DAG folder or S3 bundle and configure their connections. Do not register the same DAG ID in multiple bundles. Configure credentials privately rather than committing secrets or SMTP app passwords.

If an existing PostgreSQL volume is incompatible with the current Compose configuration, inspect its databases, authentication rules and mounts before resetting anything. Deleting a volume destroys its persisted data. Distinct Compose project names help isolate independent lab environments.

## Homework — CSV → PostgreSQL with Hourly Refresh

The homework provides business units with a single order-line-level view combining order status, product details and quantities. Three CSV files from the [retail_db dataset](https://github.com/erkansirin78/datasets/tree/master/retail_db) are loaded into the `staging` schema of `traindb` and joined in the `serving` schema.

### DAG workflow

```mermaid
flowchart LR
    T1[Create staging schema] --> T2[Load orders]
    T2 --> T3[Load order items]
    T3 --> T4[Load products]
    T4 --> T5[Create serving schema]
    T5 --> T6[Create product status view]
```

- DAG ID: `airflow_hw1`; schedule: `@hourly`; `catchup=False`; `max_active_runs=1`.
- SQL operators create the schemas and view; SSH operators run a reusable CSV loader on `spark_client`.
- Transactional `TRUNCATE + INSERT` refreshes each table without dropping view dependencies or accumulating repeated records.
- `serving.v_product_status_track` is a regular SQL view over the staging tables. It exposes order-level status at order-line grain; the source does not provide independent product-level delivery or payment status.

![All six homework tasks succeeded](homework/screenShots/02-dag-graph-success.png)

### Results and repeatability

| Relation | Initial count | After run 5 | Duplicate/null keys after run 5 |
|---|---:|---:|---:|
| `staging.orders` | 68,883 | 68,883 | 0 |
| `staging.order_items` | 172,198 | 172,198 | 0 |
| `staging.products` | 1,345 | 1,345 | 0 |
| `serving.v_product_status_track` | 172,198 | 172,198 | 0 |

Five manual DAG runs completed successfully, with **30 successful task instances**. SQL validation after the fifth run confirmed unchanged initial/final counts and zero duplicate/null key metrics. These checks support repeatability; full row-content equivalence was not tested. Hourly scheduling is configured, but scheduled runs were not part of the recorded validation; unpause the DAG to enable them.

![Five successful DAG runs](homework/screenShots/08-dag-rerun-success.png)

![Final SQL repeatability checks](homework/screenShots/07-idempotency-check.png)

The full solution, source code, deployment commands and additional screenshots are available in [airflow_homework1_solution.md](homework/airflow_homework1_solution.md).

## References

- Veri Bilimi Okulu — Data Engineering Bootcamp, Week 13 live examples and reference notes.
- [Apache Airflow documentation](https://airflow.apache.org/docs/)
- [PostgreSQL documentation](https://www.postgresql.org/docs/16/)
- [Docker documentation](https://docs.docker.com/)
- [Apache Spark documentation](https://spark.apache.org/docs/latest/)
- [Source datasets](https://github.com/erkansirin78/datasets)
