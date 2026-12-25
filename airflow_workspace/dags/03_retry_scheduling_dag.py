from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG, get_current_context
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator


def extract_with_retry():

    context = get_current_context()
    try_number = context["ti"].try_number

    print(f"Current attempt: {try_number}")

    if try_number == 1:
        raise RuntimeError("Simulated source connection failure")

    print("Source connection successful")
    print("Data extraction completed")


default_args = {
    "owner": "data_engineer",
    "retries": 2,
    "retry_delay": timedelta(seconds=30)
}


with DAG(
    dag_id="retry_scheduling_pipeline",
    description="Airflow scheduling and retry demonstration",
    default_args=default_args,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="0 6 * * *",
    catchup=False,
    tags=["ecommerce", "retry", "scheduling"]
) as dag:

    start = EmptyOperator(
        task_id="start_pipeline"
    )

    extract = PythonOperator(
        task_id="extract_with_retry",
        python_callable=extract_with_retry
    )

    end = EmptyOperator(
        task_id="end_pipeline"
    )

    start >> extract >> end