# Week 14 — DataOps, Airflow DAG Bundles & CI/CD

This week of the **Data Engineering Bootcamp (15th Cohort)**, organized by Veri Bilimi Okulu and taught by Erkan Şirin, focuses on DataOps practices and the continuous integration and deployment of data pipelines using Apache Airflow 3.

The main objective is to manage pipeline definitions and application code in a version-controlled repository, deploy them automatically, and reliably deliver clean data to downstream consumers.

## Topics

- DataOps principles and the data pipeline lifecycle
- Apache Airflow 3 DAG Bundles
- Local, S3 and Git-backed DAG discovery
- GitDagBundle configuration and automatic synchronization
- GitHub branch management, Pull Requests and code review
- CI/CD for data engineering workflows
- Asset-based scheduling and dependencies
- Remote application execution with SSHOperator
- Data quality validation and reproducible full loads

## Tools and technologies

| Technology | Purpose |
| --- | --- |
| Apache Airflow 3.4.0 | Workflow orchestration and DAG discovery |
| Git / GitHub | Version control and branch-based deployment |
| GitDagBundle | Discover DAG definitions from a Git repository |
| RustFS | S3-compatible object storage |
| Apache Spark 4.1.4 / PySpark | Data transformation and quality checks |
| PostgreSQL 16 | Metadata and cleaned data storage in separate services |
| Docker Compose | Local infrastructure and networking |

## DAG Bundles

A DAG Bundle defines where Airflow obtains the files needed to discover and execute DAGs.

| Bundle | Source | Typical use |
| --- | --- | --- |
| LocalDagBundle | Local filesystem | Local development |
| S3DagBundle | S3-compatible object storage | Centralized distribution of DAG files |
| GitDagBundle | Git repository | Version-controlled DAG deployment |

For the assignment, the Git bundle tracks the `main` branch of a dedicated application repository and refreshes every 30 seconds. Local DAG discovery is not required.

GitDagBundle synchronizes code; it does not itself trigger an ETL run when a commit arrives. The assignment combines Git synchronization with a scheduled commit-change check in Airflow to execute the pipeline for newly observed versions.

## Week 14 assignment — Store Transactions DataOps Pipeline

The practical assignment implements an end-to-end ETL pipeline that reads dirty store transactions from RustFS, standardizes and validates records using PySpark, removes duplicate records, and loads the results into PostgreSQL.

```mermaid
flowchart LR
    DEV["GitHub dev branch"] -->|Pull Request and review| MAIN["main branch"]
    MAIN -->|GitDagBundle| AF["Apache Airflow"]
    AF -->|Automatic SFTP deployment and SSHOperator| SP["spark_client / PySpark"]
    RAW["RustFS: Bronze"] -->|S3A read| SP
    SP -->|JDBC full load| PG["PostgreSQL: traindb"]
```

### Validated results from the successful initial run

| Metric | Result |
| --- | ---: |
| Raw records | 37,853 |
| Invalid records removed | 0 |
| Duplicate records removed | 31,912 |
| Clean records loaded | 5,941 |
| Duplicate groups in PostgreSQL after loading | 0 |

The duplicate rule compares complete standardized records. Without a unique transaction identifier, it is an explicit data-quality assumption rather than proof that every identical record represents the same business transaction.

### Application repository

[DataOps Store Transactions](https://github.com/nurdankrhn/dataops-store-transactions)

The dedicated repository contains the Airflow DAG and PySpark application. Its `dev` branch is used for development and `main` is the deployed branch. Access may require GitHub repository permission.

See the [detailed homework README](homework/README.md) for the architecture, infrastructure, deployment steps, checks and execution results.

## Local environment

The course Docker Compose environment provides Airflow, its metadata database, RustFS and `spark_client`. The assignment also adds `postgres-train` as a separate PostgreSQL service for business data.

Run infrastructure commands from `week14/`:

```bash
docker compose config --quiet
docker compose up --build -d
docker compose ps -a
```

| Service | Local access |
| --- | --- |
| Airflow | https://localhost:8080 |
| RustFS Console | http://localhost:9001 |
| RustFS S3 API | http://localhost:9000 |
| PostgreSQL training database | localhost:5433 |

Generate or retain the appropriate local TLS certificates and Fernet key before starting Airflow. Configure Git and SSH connections in Airflow, and keep tokens, private keys and local credentials out of version control.

## References

- [Apache Airflow — DAG Bundles](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/dag-bundles.html)
- [Apache Airflow — Git Provider](https://airflow.apache.org/docs/apache-airflow-providers-git/stable/bundles/index.html)
- [Apache Airflow — SSHOperator](https://airflow.apache.org/docs/apache-airflow-providers-ssh/stable/_api/airflow/providers/ssh/operators/ssh/index.html)
- [Apache Spark — JDBC Data Source](https://spark.apache.org/docs/latest/sql-data-sources-jdbc.html)
- [Course dataset](https://raw.githubusercontent.com/erkansirin78/datasets/refs/heads/master/dirty_store_transactions.csv)
