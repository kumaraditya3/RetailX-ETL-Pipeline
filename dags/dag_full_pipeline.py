from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime

default_args = {
    "owner": "retailx",
    "start_date": datetime(2024, 10, 1),
    "retries": 0
}

with DAG(
    dag_id="full_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["master", "retailx"]
) as dag:

    trigger_bronze = TriggerDagRunOperator(
        task_id="trigger_bronze",
        trigger_dag_id="bronze_ingestion",
        wait_for_completion=True
    )

    trigger_silver = TriggerDagRunOperator(
        task_id="trigger_silver",
        trigger_dag_id="silver_transform",
        wait_for_completion=True
    )

    trigger_gold = TriggerDagRunOperator(
        task_id="trigger_gold",
        trigger_dag_id="gold_aggregation",
        wait_for_completion=True
    )

    # Task dependency chain
    trigger_bronze >> trigger_silver >> trigger_gold