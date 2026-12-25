from datetime import datetime, timezone
from pathlib import Path

from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.filesystem import FileSensor


FILE_PATH = str(
    Path(__file__).resolve().parent.parent
    / "sensor_data"
    / "orders.csv"
)


with DAG(
    dag_id="file_sensor_pipeline",
    description="Wait for incoming orders file",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["ecommerce", "sensor", "etl"]
) as dag:

    start = EmptyOperator(
        task_id="start_pipeline"
    )

    wait_for_file = FileSensor(
        task_id="wait_for_orders_file",
        filepath=FILE_PATH,
        fs_conn_id="fs_default",
        poke_interval=10,
        timeout=300,
        mode="reschedule"
    )

    process_orders = BashOperator(
        task_id="process_orders",
        bash_command=f'cat "{FILE_PATH}"'
    )

    end = EmptyOperator(
        task_id="end_pipeline"
    )

    start >> wait_for_file >> process_orders >> end