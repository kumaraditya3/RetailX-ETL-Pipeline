from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sensors.filesystem import FileSensor
from datetime import datetime, timezone

BASE_PATH = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline"

default_args = {
    "owner": "retailx",
    "start_date": datetime(2024, 10, 1),
    "retries":0
}
with DAG(
    dag_id = "bronze_ingestion",
    default_args = default_args,
    schedule_interval = "@daily",
    catchup = False,
    max_active_runs=1,
    tags=["bronze","ingestion","retailx"]
) as dag:
    check_raw_data_exists = FileSensor(
        task_id = "check_raw_data_exists",
        filepath = f"{BASE_PATH}/data/raw/olist_orders_dataset.csv",
        poke_interval = 30,
        timeout = 300
    )

    ingest_orders = SparkSubmitOperator(
        task_id = "ingest_orders",
        application = f"{BASE_PATH}/spark_jobs/bronze/ingest_orders.py",

    )

    ingest_products = SparkSubmitOperator(
        task_id="ingest_products",
        application=f"{BASE_PATH}/spark_jobs/bronze/ingest_products.py"
    )

    ingest_customers = SparkSubmitOperator(
        task_id="ingest_customers",
        application=f"{BASE_PATH}/spark_jobs/bronze/ingest_customers.py"
    )

    def log_completion(**context):
        completed_at = datetime.now(timezone.utc).isoformat()
        print(f"Bronze ingestion completed at: {completed_at}")
        context["ti"].xcom_push(key="bronze_completed_at", value=completed_at)

    log_bronze_completion = PythonOperator(
        task_id = "log_bronze_completion",
        python_callable = log_completion

    )

    #Task dependency chain:
    check_raw_data_exists >> [ingest_orders, ingest_products, ingest_customers] >> log_bronze_completion


