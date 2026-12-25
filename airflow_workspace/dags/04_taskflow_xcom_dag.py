from datetime import datetime, timezone

from airflow.sdk import dag, task


@dag(
    dag_id="taskflow_xcom_pipeline",
    description="E-commerce TaskFlow and XCom demonstration",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["ecommerce", "taskflow", "xcom"]
)
def ecommerce_pipeline():

    @task
    def extract_orders():

        orders = [
            {"order_id": 101, "amount": 500},
            {"order_id": 102, "amount": 800},
            {"order_id": 103, "amount": 1200}
        ]

        print(f"Extracted {len(orders)} orders")

        return orders

    @task
    def transform_orders(orders):

        summary = {
            "total_orders": len(orders),
            "total_revenue": sum(
                order["amount"] for order in orders
            )
        }

        print(summary)

        return summary

    @task
    def load_summary(summary):

        print("Final E-commerce Summary")
        print(f"Total Orders: {summary['total_orders']}")
        print(f"Total Revenue: {summary['total_revenue']}")

    orders = extract_orders()
    summary = transform_orders(orders)
    load_summary(summary)


ecommerce_pipeline()