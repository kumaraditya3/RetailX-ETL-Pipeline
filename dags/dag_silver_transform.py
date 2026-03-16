from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.exceptions import AirflowException
from datetime import datetime, timezone
from pyspark.sql import SparkSession

BASE_PATH = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline"

default_args = {
    "owner": "retailx",
    "start_date": datetime(2024, 10, 1),
    "retries": 0,
    "depends_on_past": True
}

with DAG(
    dag_id="silver_transform",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False
) as dag:

    def validate_bronze(**context):
        spark = SparkSession.builder.appName("validate_bronze").getOrCreate()
        paths = {
            "orders": f"{BASE_PATH}/data/bronze/orders",
            "products": f"{BASE_PATH}/data/bronze/products",
            "customers": f"{BASE_PATH}/data/bronze/customers"
        }
        counts = {}
        for name, path in paths.items():
            count = spark.read.parquet(path).count()
            if count == 0:
                raise AirflowException(f"Bronze {name} is empty!")
            counts[name] = count
            print(f"Bronze {name} count: {count}")

        context["ti"].xcom_push(key="bronze_counts", value=counts)
        spark.stop()


    validate_bronze_data = PythonOperator(
        task_id="validate_bronze_data",
        python_callable=validate_bronze
    )

    enrich_orders = SparkSubmitOperator(
        task_id="enrich_orders",
        application=f"{BASE_PATH}/spark_jobs/silver/enrich_orders.py"
    )

    compute_delivery_metrics = SparkSubmitOperator(
        task_id="compute_delivery_metrics",
        application=f"{BASE_PATH}/spark_jobs/silver/delivery_metrics.py"
    )


    def notify_complete(**context):
        counts = context["ti"].xcom_pull(task_ids="validate_bronze_data", key="bronze_counts")
        completed_at = datetime.now(timezone.utc).isoformat()
        print(
            f"Bronze validated: orders={counts['orders']}, products={counts['products']}, customers={counts['customers']}. Silver layer completed at {completed_at}.")


    notify_silver_complete = PythonOperator(
        task_id="notify_silver_complete",
        python_callable=notify_complete
    )

    # Task dependency chain
    validate_bronze_data >> enrich_orders >> compute_delivery_metrics >> notify_silver_complete

