Airflow ETL Mini Project – Snowflake Integration
📌 Project Overview

This project demonstrates how to build and orchestrate an ETL pipeline using Apache Airflow 3.1.7 in a Dockerized environment.

The pipeline:

Extracts a diabetes health dataset from GitHub

Transforms the dataset by filtering specific records

Loads the processed data into Snowflake

Runs on an hourly schedule

Ensures idempotent execution

This project combines Data Engineering and DevOps practices using containerization and environment management.

🛠 Technologies Used

Apache Airflow 3.1.7

Snowflake Cloud Data Warehouse

Docker & Docker Compose

Python (requests, pandas, snowflake-connector-python)

Ubuntu WSL

🏗 Architecture Overview

Local Host (WSL)
⬇
Docker Container (Airflow)
⬇
Snowflake Data Warehouse

Volume Mapping:

./dags  →  /opt/airflow/dags  
./logs  →  /opt/airflow/logs  


This allows local workflow development while executing inside a containerized Airflow environment.

📂 Project Structure
mini_project-etl/
│
├── dags/
│   └── health_etl.py
│
├── docker-compose.yml
├── requirements.txt
├── .env (excluded from Git)
└── README.md

🔄 ETL Workflow
1️⃣ Extract

The dataset is downloaded from:

https://raw.githubusercontent.com/jbrownlee/Datasets/master/pima-indians-diabetes.data.csv

2️⃣ Transform

Column names are assigned

Rows are filtered where:

Glucose > 120


Processed file saved temporarily inside:

/tmp/

3️⃣ Load

The transformed dataset is loaded into:

HEALTH_DATASET.MINI_PROJECT.AIRFLOW_NAME


Before loading, the table is truncated to prevent duplicates.

This ensures the pipeline is idempotent.

⏰ Scheduling

The DAG runs:

@hourly


Retry policy:

2 retries

5 minutes delay between retries

🔐 Snowflake Configuration

Snowflake credentials are stored securely in a .env file and injected into the container during runtime.

Example variables:

SNOWFLAKE_ACCOUNT=
SNOWFLAKE_USER=
SNOWFLAKE_PASSWORD=
SNOWFLAKE_ROLE=
SNOWFLAKE_WAREHOUSE=
SNOWFLAKE_DATABASE=
SNOWFLAKE_SCHEMA=


.env is excluded from Git using .gitignore.

▶️ How to Run the Project

Clone the repository

Create a .env file with Snowflake credentials

Run:

docker compose up


Open Airflow UI:

http://localhost:8085


Trigger the DAG manually or wait for scheduled execution

📊 Verification in Snowflake
USE DATABASE HEALTH_DATASET;
USE SCHEMA MINI_PROJECT;

SELECT COUNT(*) FROM AIRFLOW_NAME;
SELECT MIN(Glucose), MAX(Glucose) FROM AIRFLOW_NAME;


Minimum Glucose should be greater than 120.

📚 Key Learnings

Orchestrating ETL pipelines with Airflow

Containerized workflow execution using Docker

Snowflake integration from Python

Volume mapping and environment variable injection

Idempotent pipeline design

Differences between data warehouses and data lakes

👨‍💻 Author

Chidiebere Uduh
Data Engineering & DevOps Enthusiast