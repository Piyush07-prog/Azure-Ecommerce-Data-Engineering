from datetime import datetime, timezone, timedelta
from pathlib import Path
import os
import subprocess
import requests

from airflow.sdk import dag, task, Connection
from airflow.providers.standard.operators.empty import EmptyOperator


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DBT_EXECUTABLE = PROJECT_ROOT / ".venv_dbt/bin/dbt"
DBT_PROJECT = PROJECT_ROOT / "ecommerce"
DBT_PROFILES = Path.home() / ".dbt"


def execute_dbt(command):

    # Get SQL credentials from Airflow connection
    conn = Connection.get("databricks_sql_oauth")

    host = conn.host.rstrip("/")

    # Generate fresh OAuth access token
    response = requests.post(
        f"{host}/oidc/v1/token",
        auth=(conn.login, conn.password),
        data={
            "grant_type": "client_credentials",
            "scope": "sql"
        },
        timeout=30
    )

    response.raise_for_status()

    access_token = response.json()["access_token"]

    print("SQL OAuth authentication successful!")

    # Pass token securely to dbt
    env = os.environ.copy()
    env["DBT_ACCESS_TOKEN"] = access_token

    # Execute dbt command
    subprocess.run(
        [
            str(DBT_EXECUTABLE),
            command,
            "--project-dir",
            str(DBT_PROJECT),
            "--profiles-dir",
            str(DBT_PROFILES)
        ],
        env=env,
        check=True,
        timeout=900
    )

    print(f"dbt {command} completed successfully!")


@dag(
    dag_id="dbt_orchestration_pipeline",
    description="Automated dbt transformations and testing",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "dbt", "databricks"]
)
def dbt_orchestration_pipeline():

    start = EmptyOperator(task_id="start_pipeline")

    @task(execution_timeout=timedelta(minutes=20))
    def dbt_debug():
        execute_dbt("debug")

    @task(execution_timeout=timedelta(minutes=20))
    def dbt_run():
        execute_dbt("run")

    @task(execution_timeout=timedelta(minutes=20))
    def dbt_test():
        execute_dbt("test")

    end = EmptyOperator(task_id="end_pipeline")

    start >> dbt_debug() >> dbt_run() >> dbt_test() >> end


dbt_orchestration_pipeline()