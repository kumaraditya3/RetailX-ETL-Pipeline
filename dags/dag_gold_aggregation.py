from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.exceptions import AirflowException
from datetime import datetime, timedelta
import sys
sys.path.append("/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline")
from config.spark_config import BASE_PATH, JAR_PATH
from config.db_config import DB_URL, DB_USER, DB_PASSWORD

default_args = {
    "owner": "retailx",
    "start_date": datetime(2024, 10, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email": ["retailx_alerts@example.com"]
}

with DAG(
    dag_id="gold_aggregation",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False
) as dag:

    revenue_by_category = SparkSubmitOperator(
        task_id="revenue_by_category",
        application=f"{BASE_PATH}/spark_jobs/gold/revenue_by_category.py",
        py_files=f"{BASE_PATH}/config/spark_config.py",
        conn_id="spark_default"
    )

    customer_rfm = SparkSubmitOperator(
        task_id="customer_rfm",
        application=f"{BASE_PATH}/spark_jobs/gold/customer_rfm.py",
        py_files='/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/config/spark_config.py',
        conn_id='spark_default'
    )

    seller_performance = SparkSubmitOperator(
        task_id="seller_performance",
        application=f"{BASE_PATH}/spark_jobs/gold/seller_performance.py",
        py_files=f"{BASE_PATH}/config/spark_config.py",
        conn_id="spark_default"
    )

    daily_summary_mysql = SparkSubmitOperator(
        task_id="daily_summary_mysql",
        application=f"{BASE_PATH}/spark_jobs/gold/daily_summary.py",
        jars=JAR_PATH,
        py_files=f"{BASE_PATH}/config/spark_config.py",
        conn_id="spark_default",
        dag=dag,
    )

    def check_quality(**context):
        import psycopg2
        conn = psycopg2.connect(
            host="localhost", port=5432,
            database="retailx", user=DB_USER, password=DB_PASSWORD
        )
        cursor = conn.cursor()
        cursor.execute("SELECT total_revenue FROM daily_pipeline_summary ORDER BY run_date DESC LIMIT 1")
        row = cursor.fetchone()
        conn.close()
        if row and row[0] > 0:
            return "mark_pipeline_success"
        return "raise_data_quality_alert"

    branch_quality_check = BranchPythonOperator(
        task_id="branch_quality_check",
        python_callable=check_quality
    )

    mark_pipeline_success = BashOperator(
        task_id="mark_pipeline_success",
        bash_command='echo "Pipeline succeeded at $(date)"'
    )

    def raise_alert(**context):
        raise AirflowException("Zero revenue detected — possible data issue")

    raise_data_quality_alert = PythonOperator(
        task_id="raise_data_quality_alert",
        python_callable=raise_alert
    )

    # Task dependency chain
    [revenue_by_category, customer_rfm, seller_performance] >> daily_summary_mysql >> branch_quality_check >> [mark_pipeline_success, raise_data_quality_alert]