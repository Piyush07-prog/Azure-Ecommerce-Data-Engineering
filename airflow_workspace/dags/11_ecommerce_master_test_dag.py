from datetime import datetime, timezone, timedelta
from pathlib import Path
import time
import hashlib
import os
import subprocess
import requests

from airflow.sdk import dag, task, Connection, get_current_context
from airflow.providers.standard.operators.empty import EmptyOperator


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

JOB_ID = 619208671748006

PROJECT_ROOT = Path(__file__).resolve().parents[2]

DBT_EXECUTABLE = PROJECT_ROOT / ".venv_dbt/bin/dbt"
DBT_PROJECT = PROJECT_ROOT / "ecommerce"
DBT_PROFILES = Path.home() / ".dbt"


# ==========================================
# OAUTH AUTHENTICATION
# ==========================================

def get_auth(connection_id, scope):

    conn = Connection.get(connection_id)
    host = conn.host.rstrip("/")

    response = requests.post(
        f"{host}/oidc/v1/token",
        auth=(conn.login, conn.password),
        data={
            "grant_type": "client_credentials",
            "scope": scope
        },
        timeout=30
    )

    response.raise_for_status()

    token = response.json()["access_token"]

    return host, token


# ==========================================
# DBT EXECUTION
# ==========================================

def execute_dbt(command):

    host, token = get_auth(
        "databricks_sql_oauth", "sql"
    )

    env = os.environ.copy()
    env["DBT_ACCESS_TOKEN"] = token

    subprocess.run(
        [
            str(DBT_EXECUTABLE),
            command,
            "--project-dir",
            str(DBT_PROJECT),
            "--profiles-dir",
            str(DBT_PROFILES),
            "--target",
            "test"
        ],
        env=env,
        check=True,
        timeout=900
    )

    print(f"dbt {command} completed successfully!")


# ==========================================
# MASTER AIRFLOW DAG
# ==========================================

@dag(
    dag_id="ecommerce_master_test_pipeline",
    description="End-to-end Ecommerce Data Engineering Pipeline",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=[
        "ecommerce",
        "master",
        "databricks",
        "dbt",
        "etl"
    ]
)
def ecommerce_master_pipeline():

    start = EmptyOperator(
        task_id="start_pipeline"
    )

    # --------------------------------------
    # SAFETY APPROVAL
    # --------------------------------------

    @task
    def validate_full_refresh():

        context = get_current_context()
        conf = context["dag_run"].conf or {}

        if conf.get("approve_full_refresh") is not True:
            raise ValueError(
                "Full refresh blocked. "
                "Explicit approval is required."
            )

        print("Full refresh approval received.")


    # --------------------------------------
    # LANDING FILE VALIDATION
    # --------------------------------------

    @task
    def validate_landing_files():

        host, token = get_auth(
            "databricks_sql_oauth", "sql"
        )

        headers = {
            "Authorization": f"Bearer {token}"
        }

        tables = [
            "customers",
            "sellers",
            "category_translation",
            "products",
            "orders",
            "order_items",
            "order_payments",
            "order_reviews",
            "geolocation"
        ]

        for table in tables:

            statement = (
                "SELECT COUNT(*) AS total "
                "FROM parquet.`/Volumes/ecommerce/"
                f"landing/raw_files/{table}.parquet`"
            )

            response = requests.post(
                f"{host}/api/2.0/sql/statements",
                headers=headers,
                json={
                    "warehouse_id": "a952ed8dc47417be",
                    "statement": statement,
                    "wait_timeout": "30s"
                },
                timeout=65
            )

            response.raise_for_status()
            result = response.json()

            deadline = time.monotonic() + 300

            while result["status"]["state"] in [
                "PENDING", "RUNNING"
            ]:

                if time.monotonic() > deadline:
                    raise TimeoutError(
                        f"Landing validation timed out: {table}"
                    )

                time.sleep(5)

                response = requests.get(
                    f"{host}/api/2.0/sql/statements/"
                    f"{result['statement_id']}",
                    headers=headers,
                    timeout=30
                )

                response.raise_for_status()
                result = response.json()

            if result["status"]["state"] != "SUCCEEDED":
                raise RuntimeError(
                    f"Landing validation failed: {table}"
                )

            count = int(
                result["result"]["data_array"][0][0]
            )

            if count == 0:
                raise ValueError(
                    f"Empty source file: {table}"
                )

            print(f"{table}: {count} records - PASSED")

        print("All landing files validated!")


    # --------------------------------------
    # TRIGGER DATABRICKS MASTER JOB
    # --------------------------------------

    @task
    def trigger_databricks_job():

        host, token = get_auth(
            "databricks_default", "jobs"
        )

        headers = {
            "Authorization": f"Bearer {token}"
        }

        context = get_current_context()

        idempotency_token = hashlib.sha256(
            (
                context["dag"].dag_id
                + ":"
                + context["run_id"]
            ).encode()
        ).hexdigest()

        response = requests.post(
            f"{host}/api/2.1/jobs/run-now",
            headers=headers,
            json={
                "job_id": JOB_ID,
                "idempotency_token": idempotency_token
            },
            timeout=30
        )

        response.raise_for_status()

        databricks_run_id = response.json()["run_id"]

        print("Master ETL Job triggered!")
        print("Databricks Run ID:", databricks_run_id)

        return databricks_run_id


    # --------------------------------------
    # MONITOR DATABRICKS JOB
    # --------------------------------------

    @task(
        execution_timeout=timedelta(minutes=40)
    )
    def monitor_databricks_job(databricks_run_id):

        host, token = get_auth(
            "databricks_default", "jobs"
        )

        headers = {
            "Authorization": f"Bearer {token}"
        }

        deadline = time.monotonic() + 2100

        while time.monotonic() < deadline:

            response = requests.get(
                f"{host}/api/2.1/jobs/runs/get",
                headers=headers,
                params={
                    "run_id": databricks_run_id
                },
                timeout=30
            )

            response.raise_for_status()

            state = response.json()["state"]

            lifecycle = state.get("life_cycle_state")
            result = state.get("result_state")

            print("Lifecycle:", lifecycle)
            print("Result:", result)

            if lifecycle in [
                "TERMINATED",
                "SKIPPED",
                "INTERNAL_ERROR"
            ]:

                if result == "SUCCESS":

                    print("Master ETL Job successful!")

                    return databricks_run_id

                raise RuntimeError(
                    f"Databricks failed: {lifecycle}, {result}"
                )

            time.sleep(15)

        raise TimeoutError(
            "Master ETL monitoring timed out"
        )


    # --------------------------------------
    # DBT TASKS
    # --------------------------------------

    @task(execution_timeout=timedelta(minutes=20))
    def dbt_debug():
        execute_dbt("debug")


    @task(execution_timeout=timedelta(minutes=20))
    def dbt_run():
        execute_dbt("run")


    @task(execution_timeout=timedelta(minutes=20))
    def dbt_test():
        execute_dbt("test")


    end = EmptyOperator(
        task_id="end_pipeline"
    )


    # --------------------------------------
    # TASK DEPENDENCIES
    # --------------------------------------

    approval = validate_full_refresh()

    landing = validate_landing_files()

    job_run = trigger_databricks_job()

    monitor = monitor_databricks_job(job_run)

    debug = dbt_debug()
    transform = dbt_run()
    quality = dbt_test()

    start >> approval >> landing >> job_run

    monitor >> debug >> transform >> quality >> end


ecommerce_master_pipeline()