from datetime import datetime, timezone, timedelta
import time
import hashlib
import requests

from airflow.sdk import dag, task, Connection, get_current_context
from airflow.providers.standard.operators.empty import EmptyOperator

JOB_ID = 1061000359946985


def get_databricks_auth():

    conn = Connection.get("databricks_default")
    host = conn.host.rstrip("/")

    response = requests.post(
        f"{host}/oidc/v1/token",
        auth=(conn.login, conn.password),
        data={
            "grant_type": "client_credentials",
            "scope": "jobs"
        },
        timeout=30
    )

    response.raise_for_status()

    token = response.json()["access_token"]

    headers = {
        "Authorization": f"Bearer {token}"
    }

    return host, headers


@dag(
    dag_id="databricks_job_monitoring_pipeline",
    description="Trigger and monitor Databricks Job",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "databricks", "monitoring"]
)
def databricks_monitoring_pipeline():

    start = EmptyOperator(task_id="start_pipeline")

    @task
    def trigger_databricks_job():

        host, headers = get_databricks_auth()

        context = get_current_context()

        idempotency_token = hashlib.sha256(
            context["run_id"].encode()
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

        run_id = response.json()["run_id"]

        print("Databricks Job triggered successfully!")
        print("Run ID:", run_id)

        return run_id

    @task(execution_timeout=timedelta(minutes=20))
    def monitor_databricks_job(databricks_run_id):
        host, headers = get_databricks_auth()

        deadline = time.monotonic() + 900

        while time.monotonic() < deadline:

            response = requests.get(
                f"{host}/api/2.1/jobs/runs/get",
                headers=headers,
               params={"run_id": databricks_run_id},
                timeout=30
            )

            response.raise_for_status()

            state = response.json()["state"]

            lifecycle = state.get("life_cycle_state")
            result = state.get("result_state")

            print("Run ID:", databricks_run_id)
            print("Lifecycle State:", lifecycle)
            print("Result State:", result)

            if lifecycle in [
                "TERMINATED",
                "SKIPPED",
                "INTERNAL_ERROR"
            ]:

                if result == "SUCCESS":
                    print("Databricks Job completed successfully!")
                    return databricks_run_id

                raise RuntimeError(
                    f"Databricks Job failed: {lifecycle}, {result}"
                )

            time.sleep(15)

        raise TimeoutError(
            "Databricks Job monitoring timed out"
        )

    end = EmptyOperator(task_id="end_pipeline")

    run_id = trigger_databricks_job()
    monitor = monitor_databricks_job(run_id)

    start >> run_id
    monitor >> end


databricks_monitoring_pipeline()