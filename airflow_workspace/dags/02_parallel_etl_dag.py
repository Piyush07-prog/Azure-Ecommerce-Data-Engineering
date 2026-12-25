from datetime import datetime, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.bash import BashOperator


with DAG(
    dag_id="parallel_etl_pipeline",
    description="Parallel E-commerce ETL workflow",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["ecommerce", "parallel", "etl"]
) as dag:

    start = EmptyOperator(
        task_id="start_pipeline"
    )

    orders = BashOperator(
        task_id="extract_orders",
        bash_command="echo 'Extracting orders' && sleep 5"
    )

    customers = BashOperator(
        task_id="extract_customers",
        bash_command="echo 'Extracting customers' && sleep 5"
    )

    products = BashOperator(
        task_id="extract_products",
        bash_command="echo 'Extracting products' && sleep 5"
    )

    transform = BashOperator(
        task_id="transform_data",
        bash_command="echo 'Transforming extracted data'"
    )

    end = EmptyOperator(
        task_id="end_pipeline"
    )

    start >> [orders, customers, products]

    [orders, customers, products] >> transform

    transform >> end