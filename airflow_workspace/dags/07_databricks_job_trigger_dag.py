from datetime import datetime, timezone

import requests
from airflow.sdk import dag, task, Connection

JOB_ID = 1061000359946985


@dag(
    dag_id="databricks_job_trigger_pipeline",
    description="Trigger Databricks Job using OAuth M2M",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["ecommerce", "databricks", "oauth"]
)
def databricks_job_pipeline():

    @task
    def trigger_databricks_job():

        conn = Connection.get("databricks_default")
        host = conn.host.rstrip("/")

        # OAuth authentication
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

        print("OAuth authentication successful!")

        # Trigger Databricks Job
        response = requests.post(
            f"{host}/api/2.1/jobs/run-now",
            headers={
                "Authorization": f"Bearer {token}"
            },
            json={"job_id": JOB_ID},
            timeout=30
        )

        print("Status Code:", response.status_code)

        if not response.ok:
            print(response.text)

        response.raise_for_status()

        run_id = response.json()["run_id"]

        print("Databricks Job triggered successfully!")
        print("Run ID:", run_id)

        return run_id

    trigger_databricks_job()


databricks_job_pipeline()