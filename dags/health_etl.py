from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import pandas as pd
import snowflake.connector
import os

# -----------------------
# Default arguments
# -----------------------

default_args = {
    "owner": "Chidiebere",
    "retries": 2,
    "retry_delay": timedelta(minutes=5)
}

# -----------------------
# DAG Definition
# -----------------------

with DAG(
    dag_id="health_dataset_etl",
    default_args=default_args,
    description="ETL pipeline for health dataset",
    start_date=datetime(2024, 1, 1),
    schedule="@hourly",
    catchup=False,
) as dag:

    # -----------------------
    # Task 1: Download Data
    # -----------------------

    def download_data():
        url = "https://raw.githubusercontent.com/jbrownlee/Datasets/master/pima-indians-diabetes.data.csv"
        response = requests.get(url)
        file_path = "/tmp/diabetes.csv"

        with open(file_path, "wb") as f:
            f.write(response.content)

    download_task = PythonOperator(
        task_id="download_data",
        python_callable=download_data
    )

    # -----------------------
    # Task 2: Transform Data
    # -----------------------

    def transform_data():
        columns = [
            'Pregnancies', 'Glucose', 'BloodPressure', 'SkinThickness',
            'Insulin', 'BMI', 'DiabetesPedigreeFunction', 'Age', 'Outcome'
        ]

        df = pd.read_csv("/tmp/diabetes.csv", header=None, names=columns)

        filtered_df = df[df["Glucose"] > 120]

        filtered_df.to_csv("/tmp/diabetes_filtered.csv", index=False)

    transform_task = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data
    )

    # -----------------------
    # Task 3: Load to Snowflake
    # -----------------------

    def load_to_snowflake():
        conn = snowflake.connector.connect(
            user=os.getenv("SNOWFLAKE_USER"),
            password=os.getenv("SNOWFLAKE_PASSWORD"),
            account=os.getenv("SNOWFLAKE_ACCOUNT"),
            warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
            database=os.getenv("SNOWFLAKE_DATABASE"),
            schema=os.getenv("SNOWFLAKE_SCHEMA"),
            role=os.getenv("SNOWFLAKE_ROLE"),
        )

        cur = conn.cursor()

        cur.execute("TRUNCATE TABLE AIRFLOW_NAME")

        with open("/tmp/diabetes_filtered.csv", "r") as f:
            cur.execute("""
                PUT file:///tmp/diabetes_filtered.csv @%AIRFLOW_NAME
                AUTO_COMPRESS=TRUE
            """)

        cur.execute("""
            COPY INTO AIRFLOW_NAME
            FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1)
        """)

        cur.close()
        conn.close()

    load_task = PythonOperator(
        task_id="load_to_snowflake",
        python_callable=load_to_snowflake
    )

    # -----------------------
    # Task 4: Cleanup
    # -----------------------

    def cleanup():
        if os.path.exists("/tmp/diabetes.csv"):
            os.remove("/tmp/diabetes.csv")
        if os.path.exists("/tmp/diabetes_filtered.csv"):
            os.remove("/tmp/diabetes_filtered.csv")

    cleanup_task = PythonOperator(
        task_id="cleanup",
        python_callable=cleanup
    )

    # Task Dependencies
    download_task >> transform_task >> load_task >> cleanup_task
