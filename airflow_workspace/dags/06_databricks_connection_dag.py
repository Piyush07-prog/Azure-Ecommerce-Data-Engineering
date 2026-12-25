from datetime import datetime, timezone

import requests
from airflow.sdk import dag, task, Connection


@dag(
    dag_id="databricks_connection_test",
    description="Scoped OAuth M2M connectivity test",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["ecommerce", "databricks", "oauth"]
)
def databricks_connection_pipeline():

    @task
    def test_connection():

        conn = Connection.get("databricks_default")
        host = conn.host.rstrip("/")

        response = requests.post(
            f"{host}/oidc/v1/token",
            auth=(conn.login, conn.password),
            data={
                "grant_type": "client_credentials",
                "scope": "jobs:read"
            },
            timeout=30
        )

        response.raise_for_status()
        access_token = response.json()["access_token"]

        print("OAuth authentication successful!")

        jobs = requests.get(
            f"{host}/api/2.1/jobs/list",
            headers={
                "Authorization": f"Bearer {access_token}"
            },
            timeout=30
        )

        jobs.raise_for_status()

        print("Databricks Jobs API connected successfully!")
        print("Visible jobs:", len(jobs.json().get("jobs", [])))

    test_connection()


databricks_connection_pipeline()