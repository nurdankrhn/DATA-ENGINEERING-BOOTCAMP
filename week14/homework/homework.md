# DataOps Assignment Instructions
## Problem
In this task, you will step into the role of a Data Engineer to build a data pipeline designed for processing and delivering clean data to end-users. The goal is to handle daily incoming datasets stored in object storage, clean the data, and load it into a database for business users to consume.

As a Data Engineer, your responsibilities will involve implementing the steps detailed below to ensure seamless ingestion, transformation, and delivery of high-quality data. This assignment will test your ability to work with modern data engineering tools and frameworks, including RustFS, Airflow, Pandas/PySpark, and CI/CD pipelines.


## Dataset Upload:
Download the dataset from the following URL:
https://raw.githubusercontent.com/erkansirin78/datasets/refs/heads/master/dirty_store_transactions.csv

Upload this dataset to the RustFS `dataops-bronze` bucket as the object `raw/dirty_store_transactions.csv`. You can upload the file manually or use a data-generator.

## Create a GitHub Repository:
Set up a new GitHub repository to manage your project.
Perform all your development tasks on the `dev` branch of the repository.

## Branch Management:
Merge the changes from the dev branch to the `main` branch via a Pull Request (PR). Ensure all PRs are reviewed and approved before merging.

## Trigger Airflow Workflows:
Any changes merged into the main branch must automatically trigger the Airflow workflow.

## Data Cleaning:

Use **Pandas** or **PySpark** for cleaning the dirty_store_transactions.csv file.
Ensure the cleaning script is capable of handling missing values, duplicates, and any other data quality issues.

## Code Execution Environment

Execute your **Pandas/PySpark** application within the `spark_client` container using `SSHOperator` in an Airflow DAG.

## Data Sink
Ensure that your application reads data from the object storage and writes the cleaned data into a PostgreSQL `traindb` database, `public` schema, `clean_data_transactions` table. Since the data size is small you can perform `full load` when trigger the pipeline.

## Automation of Code Deployment:
**Do not manually transfer** the Pandas/PySpark application code or DAG files to the airflow or spark_client containers.
Ensure that changes in the main branch are automatically integrated and deployed to the respective environments.

## Continuous Integration and Deployment:
Use `Git` and the Airflow Git DAG bundle (`GitDagBundle`) for Continuous Integration (CI): Airflow reads the DAGs from the `main` branch of your repository.
Use Airflow for Continuous Deployment (CD) to execute workflows triggered by repository changes.