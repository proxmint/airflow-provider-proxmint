from datetime import datetime, timezone

from airflow_provider_proxmint.operator import ProxmintFetchOperator

try:  # Airflow 3
    from airflow.sdk import DAG
except ImportError:  # Airflow 2
    from airflow import DAG

with DAG("proxmint_sticky", schedule=None, start_date=datetime(2026, 1, 1, tzinfo=timezone.utc)) as dag:
    first, second = [
        ProxmintFetchOperator(
            task_id=f"fetch_{n}", url=f"http://shop.example/{n}", country="us", session_id="{{ run_id }}"
        )
        for n in (1, 2)
    ]
    first >> second
