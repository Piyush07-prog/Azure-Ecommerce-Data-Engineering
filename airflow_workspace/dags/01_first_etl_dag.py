from datetime import datetime, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator


def extract_data():
    print("Extracting data from source")


def transform_data():
    print("Cleaning and transforming data")


def load_data():
    print("Loading data into target")


with DAG(
    dag_id="first_etl_pipeline",
    description="First E-commerce ETL workflow",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["ecommerce", "learning", "etl"]
) as dag:

    start = EmptyOperator(
        task_id="start_pipeline"
    )

    extract = PythonOperator(
        task_id="extract_data",
        python_callable=extract_data
    )

    transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data
    )

    load = PythonOperator(
        task_id="load_data",
        python_callable=load_data
    )

    end = EmptyOperator(
        task_id="end_pipeline"
    )

    start >> extract >> transform >> load >> end