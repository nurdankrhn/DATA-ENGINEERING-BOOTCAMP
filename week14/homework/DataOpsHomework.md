# Week 14 Homework — Automated Store Transactions DataOps Pipeline

## 1. Objective

Build a version-controlled data pipeline that cleans daily transaction data stored in an S3-compatible object storage system and delivers it to PostgreSQL for business users. The workflow must deploy application changes automatically after changes are merged into the `main` branch, without manually copying DAG or PySpark application files into containers.

The implementation uses Airflow for orchestration, PySpark for data processing, RustFS for raw storage, PostgreSQL for the business-facing data sink, and GitHub for source control and Pull Requests.

## 2. Architecture

```mermaid
flowchart TD
    D["Develop on dev branch"] -->|Push| PR["Pull Request / review"]
    PR -->|Merge| M["GitHub main branch"]
    M -->|GitDagBundle: 30-second refresh| A["Airflow Scheduler / DAG Processor"]
    A --> C{"New bundle commit?"}
    C -->|No| S["Skip deployment and ETL"]
    C -->|Yes| U["Deploy application via SFTP"]
    U --> R["Execute spark-submit using SSHOperator"]
    B["RustFS\ndataops-bronze/raw/dirty_store_transactions.csv"] -->|S3A| R
    R -->|Clean, validate, deduplicate| P["PostgreSQL\ntraindb.public.clean_data_transactions"]
    P --> V["Validate loaded row count"]
    V -->|Success| X["Record successful commit in Airflow Variable"]
```

Airflow coordinates the workflow rather than processing the data itself. The Spark application is executed inside the separate `spark_client` container. The DAG reads the PySpark application from its Git bundle working tree and deploys it through SFTP before executing it remotely.

## 3. Repository structure

Two repositories separate infrastructure and documentation from the deployable application.

### Bootcamp repository

```text
data-eng-bootcamp/
└── week14/
    ├── docker-compose.yaml
    ├── Dockerfile
    ├── requirements.txt
    ├── config/
    ├── .env                  # local only
    ├── README.md
    └── homework/
        ├── homework.md       # assignment instructions
        ├── README.md          # implementation report
        └── screenShots/
```

### Application repository

[github.com/nurdankrhn/dataops-store-transactions](https://github.com/nurdankrhn/dataops-store-transactions)

```text
dataops-store-transactions/
├── applications/
│   └── clean_store_transactions.py
├── dags/
│   └── store_transactions_dag.py
├── .gitignore
└── README.md
```

All application development is performed on `dev`. Airflow follows `main` only. Changes should reach `main` through an independently reviewed and approved Pull Request.

## 4. Infrastructure

| Service | Configuration / purpose |
| --- | --- |
| Airflow 3.4.0 | LocalExecutor, API server on HTTPS port 8080, scheduler, DAG processor and triggerer |
| `postgres` | PostgreSQL 16 for Airflow metadata |
| `postgres-train` | PostgreSQL 16, database `traindb`, schema `public`, user `train` |
| `rustfs` | Object storage, API port 9000 and console port 9001 |
| `spark_client` | Spark 4.1.4, Python 3.12, Java 21, SSH service |
| Hadoop client | 3.4.2, verified inside the Spark container |
| S3A dependency | `org.apache.hadoop:hadoop-aws:3.4.2` |
| JDBC driver | `org.postgresql:postgresql:42.7.5` |

### 4.1. Compose configuration

The course Compose file was extended with a separate PostgreSQL service for the clean data, keeping the Airflow metadata database isolated.

```yaml
services:
  postgres-train:
    image: postgres:16
    environment:
      POSTGRES_USER: train
      POSTGRES_PASSWORD: ${TRAIN_DB_PASSWORD}
      POSTGRES_DB: traindb
    ports:
      - "127.0.0.1:5433:5432"
    volumes:
      - postgres-train-data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD", "pg_isready", "-U", "train", "-d", "traindb"]
      interval: 10s
      timeout: 5s
      retries: 5
    restart: always

volumes:
  postgres-train-data:
```

Add this service and volume to the existing Compose file; retain the course's existing services and volumes. Configure `TRAIN_DB_PASSWORD` in the local `.env` file, along with the Airflow UID and Fernet key. Use local certificates for the HTTPS Airflow API and UI.

From `week14/`:

```bash
docker compose config --quiet
docker compose up --build -d
docker compose ps -a

docker compose exec postgres-train \
  psql -U train -d traindb -c "SELECT current_database();"

docker compose exec spark_client bash -lc \
  'ls "$SPARK_HOME"/jars/hadoop-client-api-*.jar'
```

The Airflow initialization container is expected to exit with code 0 after its initialization tasks finish. The remaining services should be running.

### 4.2. GitDagBundle

In the common Airflow environment section:

```yaml
AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST: >-
  [
    {
      "name": "dataops_github_repo",
      "classpath": "airflow.providers.git.bundles.git.GitDagBundle",
      "kwargs": {
        "tracking_ref": "main",
        "git_conn_id": "github_conn",
        "repo_url": "https://github.com/nurdankrhn/dataops-store-transactions.git",
        "subdir": "dags",
        "refresh_interval": 30
      }
    }
  ]
```

The Git bundle is the only configured DAG source for this project. The initial absence of `dags/` on `main` can produce a missing-path warning or zero discovered files until the first merge.

### 4.3. Airflow connections

| Connection ID | Type | Host | Authentication |
| --- | --- | --- | --- |
| `github_conn` | Git | Application repository HTTPS URL | GitHub username and read-only personal access token |
| `spark_ssh_conn` | SSH | `spark_client:22` | `ssh_train` and the local SSH credential |

Create the connections in **Admin → Connections**. A private GitHub repository requires a token with access to its contents. Verify the Git bundle by observing the DAG processor logs rather than relying on the generic connection-test indicator.

```bash
docker compose logs --tail 80 airflow-dag-processor
docker compose exec spark_client service ssh status
docker compose exec airflow-scheduler getent hosts spark_client
```

A local training environment may accept unknown SSH host keys. Production environments should validate server host keys and use separately managed credentials, preferably a secrets backend or key-based authentication.

![Airflow SSH connection](screenShots/03-spark-ssh-connection.png)

## 5. Source data

Download the dataset:

[dirty_store_transactions.csv](https://raw.githubusercontent.com/erkansirin78/datasets/refs/heads/master/dirty_store_transactions.csv)

Open the RustFS console at http://localhost:9001 and upload the CSV into:

```text
Bucket: dataops-bronze
Object: raw/dirty_store_transactions.csv
```

Spark reads it via:

```text
s3a://dataops-bronze/raw/dirty_store_transactions.csv
```

The Spark S3A configuration uses the Docker-internal endpoint `http://rustfs:9000`, region `us-east-1`, path-style access and the configured local storage credentials.

![Bronze dataset in RustFS](screenShots/04-rustfs-bronze-dataset.png)

## 6. PySpark application

Application: `applications/clean_store_transactions.py`.

The input CSV is initially read as strings. This avoids silently losing malformed values during automatic schema inference. The DataFrame transformations then:

| Field / rule | Transformation |
| --- | --- |
| Column names | Trim and lowercase column names |
| `store_id` | Trim and uppercase |
| `store_location` | Remove unwanted leading/trailing non-letter characters and trim |
| `product_category` | Trim and standardize capitalization |
| `product_id` | Keep the eight-digit identifier and remove trailing nondigit characters |
| `mrp`, `cp`, `discount`, `sp` | Remove currency symbols and commas; safely cast to decimal(12,2) |
| `date` | Rename to `transaction_date` and safely cast to date |
| Missing / invalid data | Reject null values, empty required text, invalid product IDs and invalid monetary ranges |
| Duplicates | Apply `dropDuplicates()` after standardization across all columns |

Safe casts produce nulls for invalid values, which are rejected during the data-quality checks. The price rules require positive MRP, nonnegative CP, discount and SP, and discount not exceeding MRP.

Because the dataset does not expose a unique transaction identifier, the eight-digit product-ID rule and full-row deduplication are explicit cleaning assumptions. They should be reviewed against the business's real data contracts before use in production.

The application reports raw, invalid, duplicate and clean row counts. An empty clean DataFrame raises an exception before loading.

### Data sink

```text
JDBC URL: jdbc:postgresql://postgres-train:5432/traindb
Table:    public.clean_data_transactions
Mode:     overwrite
```

The pipeline uses full load because of the small dataset size. Reprocessing unchanged input should replace rather than append records. Spark JDBC overwrite may recreate the table; in production, a transactional staging-and-swap approach may be preferable to preserve availability, constraints and grants.

The subsequent application revision includes a row-count validation: it reads back the PostgreSQL target and raises an error if its count differs from `clean_count`.

## 7. Airflow DAG and automated deployment

DAG file: `dags/store_transactions_dag.py`

DAG ID: `store_transactions_dataops`

| Task | Responsibility |
| --- | --- |
| `check_new_commit` | Compare the current Git bundle commit with the last successfully processed SHA; skip downstream tasks when unchanged |
| `deploy_application` | Transfer the application from the versioned Git bundle to `spark_client` via SFTP using the Airflow SSH connection |
| `run_spark_etl` | Use SSHOperator to execute the PySpark application remotely |
| `record_successful_commit` | Save the commit SHA to an Airflow Variable only after the previous tasks succeed |

```text
check_new_commit >> deploy_application >> run_spark_etl >> record_successful_commit
```

The deployment task copies the application automatically to `/home/ssh_train/clean_store_transactions.py`. No manual `docker cp` or manual copying of application source into the container is part of the pipeline.

The SSH command is:

```bash
/opt/spark/bin/spark-submit \
  --master local[2] \
  --packages org.apache.hadoop:hadoop-aws:3.4.2,org.postgresql:postgresql:42.7.5 \
  /home/ssh_train/clean_store_transactions.py
```

### Scheduling and commit tracking

- GitDagBundle refresh interval: 30 seconds.
- DAG schedule: `* * * * *` (every minute).
- `catchup=False`: do not create historical schedule runs.
- `max_active_runs=1`: only one active workflow run at a time.
- `is_paused_upon_creation=False`: start scheduling when first discovered.
- Airflow Variable: `store_transactions_last_successful_commit`.

The commit check is based on the actual versioned bundle checkout, not the latest remote HEAD alone. After a successful ETL, subsequent checks of the same commit skip the deployment and processing tasks. On failure, the previous successful SHA is retained, allowing retry.

This is a polling-based CI/CD demonstration, not a webhook-based event trigger. Scheduled DAG runs may exist even when nothing changes. If several merges occur between checks, intermediate revisions can be coalesced into the latest observed bundle revision. Daily data ingestion is not triggered by a new object alone in this implementation.

## 8. Git workflow

In the application repository:

```bash
git switch dev
python3 -m py_compile applications/clean_store_transactions.py \
  dags/store_transactions_dag.py
git add applications/clean_store_transactions.py dags/store_transactions_dag.py
git commit -m "[+] DataOps: Implement automated PySpark ETL pipeline"
git push origin dev
```

1. Verify that changes made only on `dev` are not discovered by the deployed Airflow instance.
2. Open a Pull Request with `dev` as the compare branch and `main` as the base branch.
3. Request an independent reviewer and merge only after approval, as required by the assignment.
4. Airflow discovers the merged DAG through GitDagBundle and the commit check starts the ETL automatically.
5. Observe the SFTP deployment, remote Spark execution and successful commit recording in Airflow.
6. Verify the loaded data in PostgreSQL.

The initial DAG run was observed as a scheduled run and completed successfully. Formal PR review/approval should be evidenced with the actual approved Pull Request; this report does not assert reviewer approval without that evidence.

## 9. Execution results and validation

### Initial successful run

| Metric | Observed result |
| --- | ---: |
| Raw CSV rows | 37,853 |
| Invalid rows removed | 0 |
| Duplicate rows removed | 31,912 |
| Clean rows | 5,941 |
| PostgreSQL row count | 5,941 |
| Duplicate groups in PostgreSQL | 0 |

Record accounting: **37,853 − 31,912 − 0 = 5,941**. About 84.3% of the raw rows were duplicates under the full-standardized-row comparison rule.

The Airflow task logs showed successful remote execution and a schema with decimal monetary columns and a date-typed transaction date. The PostgreSQL queries independently confirmed the target row count, table schema and absence of duplicate groups.

![Successful DAG execution](screenShots/09-airflow-dag-success.png)

![PySpark data quality report](screenShots/10-spark-etl-data-quality-report.png)

### PostgreSQL data validation

From the `week14/` directory:

```bash
docker compose exec postgres-train psql -U train -d traindb
```

Run the following in psql:

```sql
SELECT COUNT(*)
FROM public.clean_data_transactions;

SELECT *
FROM public.clean_data_transactions
LIMIT 10;

SELECT COUNT(*) AS duplicate_groups
FROM (
    SELECT
        store_id, store_location, product_category,
        product_id, mrp, cp, discount, sp, transaction_date
    FROM public.clean_data_transactions
    GROUP BY
        store_id, store_location, product_category,
        product_id, mrp, cp, discount, sp, transaction_date
    HAVING COUNT(*) > 1
) AS duplicates;
```

Inspect the schema using the psql meta-command:

```text
\d public.clean_data_transactions
```

Observed schema: text for IDs, store location and category; `numeric(12,2)` for monetary values; `date` for transaction date.

![PostgreSQL data validation](screenShots/11-postgresql-data-validation.png)

### Repeat deployment and idempotency test

A second application revision adds the PostgreSQL read-back count check. Merge the revision through a new PR, then inspect the new scheduled run and the following unchanged-commit run.

Expected evidence with the same input:

- The newly merged application is automatically deployed.
- The log shows `POSTGRESQL LOAD VALIDATION` with an expected and loaded count of 5,941.
- The target row count remains 5,941 instead of doubling.
- On a subsequent run for the same SHA, downstream deployment and ETL tasks are skipped.

![PostgreSQL Full Load Validation](screenShots/13-full-load-validation.png)

Use actual logs/screenshots to confirm these repeat-test results before reporting them as measured outcomes.

## 10. Troubleshooting and lessons learned

- **YAML indentation:** The added PostgreSQL service must be nested correctly under `services:`, and named volumes must remain at the root level.
- **GitHub authentication:** Initial private-repository clone failures were resolved after the connection was configured; the DAG processor logs confirmed cloning and bundle refresh.
- **Python syntax failure:** An accidentally pasted shell heredoc caused a syntax error in the deployed application. Local syntax checks alone were insufficient because the deployed branch still contained the error. Correct the source through the normal Git/PR process, not by editing files inside the container.
- **SSH DNS failure:** A `Name or service not known` error during deployment indicates a hostname/network availability issue. Check the Spark container status and Docker network resolution. If needed, recreate only the Spark service so its SSH startup process is initialized cleanly.
- **Secret handling:** The lab uses disposable local credentials. Literal credentials in a training application are not suitable for production or public repositories. Do not commit personal tokens, Fernet keys, TLS private keys or reusable passwords.

A useful additional CI gate would run `py_compile` and automated data-quality tests on every PR before merge. Git synchronization provides deployment integration, but is not a substitute for an automated test suite.

## 11. Screenshot checklist

Use the actual filenames in `screenShots/`; the following naming convention organizes evidence in workflow order. Include only files that were captured and update image paths if the actual names differ.

| File | Evidence |
| --- | --- |
| `01-docker-containers.png` | Infrastructure running |
| `02-github-connection.png` | Git connection |
| `03-spark-ssh-connection.png` | SSH connection |
| `04-rustfs-bronze-dataset.png` | Uploaded CSV |
| `05-airflow-before-merge.png` | DAG not available before merge |
| `06-github-pull-request.png` | Pull Request and review |
| `07-pull-request-merged.png` | Merge to main |
| `08-git-dag-bundle-sync.png` | DAG discovery and refresh |
| `09-airflow-dag-success.png` | Successful DAG run |
| `10-spark-etl-data-quality-report.png` | Data quality report |
| `11-postgresql-data-validation.png` | Target table, count, schema, duplicate check |
| `12-cicd-second-deployment.png` | New commit automatically deployed |
| `13-full-load-validation.png` | PostgreSQL read-back row count validation |
| `14-no-new-commit-skipped.png` | Unchanged SHA skips ETL |

## 12. Conclusion

The initial end-to-end execution successfully demonstrated automated Git-backed DAG discovery, application deployment via SFTP, remote PySpark execution with SSHOperator, data cleaning and full loading of 5,941 standardized records into PostgreSQL. The commit-aware DAG separates code deployment and ETL orchestration from the processing environment and avoids routinely repeating successful work on the same version.

For production hardening, add automated PR gates, independent review enforcement, secure credential management, a durable event-based trigger when every commit must be handled individually, and a transactional full-load strategy.
