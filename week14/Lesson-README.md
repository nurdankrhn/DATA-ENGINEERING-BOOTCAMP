# DataOps demo: Airflow 3 reads its DAGs from GitHub

Airflow 3.4.0 does not read the DAG files from a local folder here. It reads them from a GitHub repository (Git DAG bundle), so a DAG is deployed with `git push` and a pull request.

```text
 VSCode (your laptop)  -->  GitHub repo: airflow-git-sync  -->  Airflow 3.4.0 (this compose)
 git commit, git push       branches: main, dev, test           Git DAG bundle: reads dags/ of the main branch
```

What is in `docker-compose.yaml`:

| Service | What it is |
|:---|:---|
| `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor`, `airflow-triggerer` | Airflow 3.4.0 (LocalExecutor), UI on https://localhost:8080 |
| `postgres` | the metadata database of Airflow |
| `rustfs` | S3 compatible object storage. API: http://localhost:9000, console: http://localhost:9001 (dataops / Ankara06) |
| `spark_client` | Spark 4.1.4 with an SSH server (ssh_train / Ankara06), for the pandas/pyspark applications |

## 1. Create a repo
- Open GitHub
- Create new repo. In my case repo name: `airflow-git-sync`
- Make sure it is private
- Generate a token (PAT) with the `repo` scope or use an existing one.

## 2. Configure Airflow
### 2.1 The Airflow user and the Fernet key
- The repository ships `.env.example`. Copy it to `.env`, which stays on your machine:
```bash
cp .env.example .env
```
- It has two values:
```text
AIRFLOW_UID=1000
AIRFLOW_FERNET_KEY=
```
- `AIRFLOW_UID` must be your host user id. Otherwise the files created in `dags`, `logs`, `config` and `plugins` are owned by root. Check it with `id -u` and change the value in `.env` if it is not 1000.
- `AIRFLOW_FERNET_KEY` encrypts the passwords of the connections (the GitHub token) in the metadata database. Generate a key and write it into `.env`:
```bash
openssl rand -base64 32 | tr '+/' '-_'
```
- Create the folders:
```bash
mkdir -p ./dags ./logs ./plugins ./config
```

### 2.2 The Git DAG bundle
- In `docker-compose.yaml`, under `&airflow-common-env`. Change `repo_url` to your own repository:
```yaml
    AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST: >-
      [
        {"name": "erkan_github_repo",
         "classpath": "airflow.providers.git.bundles.git.GitDagBundle",
         "kwargs": {"tracking_ref": "main", "git_conn_id": "github_conn",
                    "repo_url": "https://github.com/erkansirin78/airflow-git-sync.git",
                    "subdir": "dags", "refresh_interval": 30}}
      ]
```
- `tracking_ref`: the branch that Airflow follows. `subdir`: the folder of the repository with the DAG files. `refresh_interval`: Airflow looks for new commits every 30 seconds.
- The Git bundle is the only bundle in the list, so the local `dags` folder is not read.

### 2.3 HTTPS on the API server (do this BEFORE the first `docker compose up`)
The API server of Airflow 3 has native TLS support. The port stays `8080`, the scheme becomes `https`.

- Generate a self-signed certificate:
```bash
mkdir -p ./config/certs
openssl req -x509 -nodes -days 365 -newkey rsa:2048 \
  -keyout ./config/certs/airflow.key \
  -out    ./config/certs/airflow.crt \
  -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,DNS:airflow-apiserver,IP:127.0.0.1"
chmod 644 ./config/certs/airflow.crt
chmod 640 ./config/certs/airflow.key
```
- Build the CA bundle that the containers trust: the public CA certificates of the Airflow image plus the self-signed certificate. The tasks need the public ones, for example to `curl` a file from github.com. With `airflow.crt` alone they fail with `curl: (60) SSL certificate problem: unable to get local issuer certificate`.
```bash
docker run --rm --entrypoint cat apache/airflow:3.4.0 /etc/ssl/certs/ca-certificates.crt > ./config/certs/ca-bundle.crt
cat ./config/certs/airflow.crt >> ./config/certs/ca-bundle.crt
chmod 644 ./config/certs/ca-bundle.crt
```
- The `./config` directory is mounted into the containers at `/opt/airflow/config`, so no extra volume is needed.
- The settings are already in `docker-compose.yaml`, under `&airflow-common-env`:
```yaml
    AIRFLOW__API__SSL_CERT: /opt/airflow/config/certs/airflow.crt
    AIRFLOW__API__SSL_KEY: /opt/airflow/config/certs/airflow.key
    # The scheduler, the dag-processor and the tasks reach the api-server over HTTPS too
    AIRFLOW__CORE__EXECUTION_API_SERVER_URL: 'https://airflow-apiserver:8080/execution/'
    # Trust the self-signed certificate inside the containers.
    # ca-bundle.crt = the public CA certificates + airflow.crt. With airflow.crt alone,
    # curl and Python cannot verify public sites such as github.com.
    REQUESTS_CA_BUNDLE: /opt/airflow/config/certs/ca-bundle.crt
    SSL_CERT_FILE: /opt/airflow/config/certs/ca-bundle.crt
```
- The healthcheck of the `airflow-apiserver` service uses HTTPS too:
```yaml
    healthcheck:
      test: ["CMD", "curl", "--fail", "-k", "https://localhost:8080/api/v2/monitor/health"]
```
- For a certificate without a browser warning, the usual production pattern is nginx/Caddy/Traefik in front of Airflow: TLS ends there and the API server stays on plain HTTP behind it.

## 3. Docker compose up
```bash
docker compose up --build -d
```
- Browser: https://localhost:8080 (accept the self-signed certificate warning). User / password: `airflow` / `airflow`
- CLI:
```bash
curl -k https://localhost:8080/api/v2/version
{"version":"3.4.0", ...}
```

## 4. Create the `github_conn` Git connection
The bundle setting has `"git_conn_id": "github_conn"`. The repository is private, so the dag-processor cannot clone it until this connection exists. Its log shows `fatal: could not read Username for 'https://github.com'`.

### 4.1 Option A: Web UI
1. Go to **Admin -> Connections -> Add Connection**.
2. Fill in:
   - **Connection ID**: `github_conn`
   - **Connection Type**: `Git` (comes with `apache-airflow-providers-git`, which is in the Airflow image)
   - **Host**: `https://github.com/erkansirin78/airflow-git-sync.git`
   - **Login**: your GitHub username
   - **Password**: GitHub Personal Access Token (PAT) with the `repo` scope
3. **Save**

![alt text]({C458FEA9-6E3E-4229-B92E-A618271D1696}.png)

### 4.2 Option B: Airflow CLI
```bash
docker compose exec airflow-scheduler \
  airflow connections add github_conn \
    --conn-type git \
    --conn-host https://github.com/erkansirin78/airflow-git-sync.git \
    --conn-login <github-username> \
    --conn-password <github-PAT>
```
Check:
```bash
docker compose exec airflow-scheduler airflow connections get github_conn
```

### 4.3 Option C: environment variable (no UI, no CLI)
Airflow loads every environment variable named `AIRFLOW_CONN_<CONN_ID IN UPPER CASE>` as a connection. Add it under `&airflow-common-env`:
```yaml
    AIRFLOW_CONN_GITHUB_CONN: 'git+https://<user>:<PAT>@github.com/erkansirin78/airflow-git-sync.git'
```

### 4.4 Check the bundle
- After you create the connection, look at the dag-processor log: it clones the repository.
```bash
docker compose logs -f airflow-dag-processor
```
- If the error is still there, restart it: `docker compose restart airflow-dag-processor`

## 5. sshpass in the Airflow image
- `sshpass` is installed in the `Dockerfile`. It is for copying the python application scripts from an Airflow task to the `spark_client` container.
```bash
docker compose exec airflow-scheduler \
  sshpass -p Ankara06 ssh -o StrictHostKeyChecking=no ssh_train@spark_client 'echo ssh ok'
```

## 6. On your laptop open VSCode
- File -> New Window
- Clone Git Repository
- Create `dags` and `dataops_demo` directories
- `dataops_demo` is for pandas/pyspark applications
- `dags` is for Airflow DAG modules

## 7. Add dags/simple_dag.py
```python
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

start_date = datetime(2025, 10, 11)

default_args = {
    'owner': 'airflow',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}

with DAG('simple_dag', default_args=default_args, schedule='@daily', catchup=False) as dag:
    t0 = BashOperator(task_id='ls_data', bash_command='ls -l /tmp', retries=2, retry_delay=timedelta(seconds=15))

    t1 = BashOperator(task_id='download_data',
                      bash_command='curl -L -o /tmp/dirty_store_transactions.csv https://github.com/erkansirin78/datasets/raw/master/dirty_store_transactions.csv',
                      retries=2, retry_delay=timedelta(seconds=15))

    t2 = BashOperator(task_id='check_file_exists', bash_command='sha256sum /tmp/dirty_store_transactions.csv',
                      retries=2, retry_delay=timedelta(seconds=15))

    t0 >> t1 >> t2
```
- Add, commit and push to the `main` branch

## 8. See the dag on Airflow web UI
- `simple_dag` is in the list after the next refresh (30 seconds). Its bundle is `erkan_github_repo`:
```bash
docker compose exec airflow-scheduler airflow dags list
```

## 9. On VSCode create new branch named dev
- Checkout or create new branch
- Add dags/calculations_dag.py
```python
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

start_date = datetime(2025, 10, 11)

default_args = {
    'owner': 'airflow',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}

def add(**kwargs):
    x = kwargs['x']
    y = kwargs['y']
    return x + y

def multiply(**kwargs):
    x = kwargs['x']
    y = kwargs['y']
    return x * y

def divide(**kwargs):
    x = kwargs['x']
    y = kwargs['y']
    return x / y

with DAG('calculations', default_args=default_args, schedule='*/5 * * * *', catchup=False) as dag:

    t1 = PythonOperator(task_id='add', python_callable=add,
                        op_kwargs={'x': 20, 'y': 30 })

    t2 = PythonOperator(task_id='multiply', python_callable=multiply,
                        op_kwargs={'x': 20, 'y': 5 })

    t3 = PythonOperator(task_id='divide', python_callable=divide,
                        op_kwargs={'x': 20, 'y': 5 })
    t1 >> t2 >> t3
```

- Commit and push to dev

## 10. Check Airflow web UI
- The `calculations` dag should not be seen: this Airflow follows the `main` branch and the dag is only in `dev`.

## 11. PR and Merge
- On GitHub merge dev to main

## 12. Check Airflow web UI
- Now the `calculations` dag should be seen.

## 13. Setup a dev environment
- A second Airflow that follows the `dev` branch: the same compose on another machine (or VM), with only one change in the bundle setting:
```yaml
         "kwargs": {"tracking_ref": "dev", "git_conn_id": "github_conn",
```
- Now there are two environments: prod follows `main`, dev follows `dev`.

## 14. Add another dag to the dev branch
- dags/branch_python_operator_dag.py
```python
from datetime import datetime, timedelta

from airflow.sdk import DAG, task
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator

start_date = datetime(2025, 10, 11)

default_args = {
    'owner': 'train',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}


with DAG('05_branch_python_dag', default_args=default_args, schedule='*/5 * * * *', catchup=False) as dag:
    start_task = EmptyOperator(task_id='start_task')

    @task.branch(task_id="branch_op")
    def check_hour():
        hour = datetime.now().hour
        print(f"hour: {hour}")
        if hour == 0:
            return ['none_hour', 'even_hour']
        elif (hour % 2) == 0:
            return 'even_hour'
        else:
            return 'odd_hour'
    branch_op = check_hour()

    even_hour = EmptyOperator(task_id='even_hour')

    odd_hour = EmptyOperator(task_id='odd_hour')

    none_hour = PythonOperator(task_id='none_hour', python_callable=lambda: print("midnight"))

    final_task = EmptyOperator(task_id='final_task', trigger_rule='none_failed_min_one_success')

    start_task >> branch_op >> [even_hour, odd_hour, none_hour] >> final_task
```
- Git add, commit and push to dev

## 15. Dev Env Airflow Web UI
- The dev Airflow shows `05_branch_python_dag`. The prod Airflow does not.

## 16. PR, Merge dev to main
- After the merge the prod Airflow shows it too.

## 17. In VSCode create test branch
- Add new dag
- dags/hello_test_branch.py
```python
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

start_date = datetime(2025, 10, 11)

default_args = {
    'owner': 'airflow',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}

with DAG('hello_test_branch', default_args=default_args, schedule='@daily', catchup=False) as dag:
    t0 = BashOperator(task_id='hello_world', bash_command='echo hello World!!!', retries=2, retry_delay=timedelta(seconds=15))
```
- Add, commit and push
- Both prod and dev Airflow won't see `hello_test_branch` dag unless you merge test branch to dev or main.

## Next
- [notes/01_generate_quotes_newsletter.md](notes/01_generate_quotes_newsletter.md): three assets that write a newsletter to RustFS
