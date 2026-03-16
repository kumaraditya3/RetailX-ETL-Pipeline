from pyspark.sql import SparkSession
from datetime import date
from pyspark.sql import functions as F
import sys
sys.path.append("/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline")
from config.spark_config import get_spark_session, get_path
from config.db_config import DB_URL, DB_USER, DB_PASSWORD, DB_DRIVER, DB_JAR

spark = get_spark_session("daily_summary")

revenue_by_category_path = get_path("gold") + "/revenue_by_category"
revenue_by_category_df = spark.read.parquet(revenue_by_category_path)
print("Revenue by category df schema : ")
revenue_by_category_df.printSchema()

customer_rfm_path = get_path("gold") + "/customer_rfm"
customer_rfm_df = spark.read.parquet(customer_rfm_path)
print("Customer RFM schema : ")
customer_rfm_df.printSchema()

seller_performance_path = get_path("gold") + "/seller_performance"
seller_performance_df = spark.read.parquet(seller_performance_path)
print("Seller performance schema : ")
seller_performance_df.printSchema()


total_revenue = seller_performance_df.agg(F.sum("total_revenue")).collect()[0][0]
total_orders = seller_performance_df.agg(F.sum("total_orders")).collect()[0][0]

unique_customers = customer_rfm_df.count()
unique_sellers = seller_performance_df.count()

top_category = revenue_by_category_df.orderBy(F.desc("monthly_revenue")) \
    .select("product_category_name_english") \
    .first()[0]

champion_customers = customer_rfm_df.filter(F.col("customer_segment") == "Champion").count()

summary_df = spark.createDataFrame([{
    "run_date":str(date.today()),
    "total_revenue":float(total_revenue),
    "total_orders":float(total_orders),
    "unique_customers":int(unique_customers),
    "unique_sellers":int(unique_sellers),
    "top_category":str(top_category),
    "champion_customers":int(champion_customers)
}])

print("Daily Summary: ")
summary_df.show(truncate=False)
summary_df.printSchema()


summary_df.write \
    .format("jdbc") \
    .option("url", DB_URL) \
    .option("dbtable", "daily_pipeline_summary") \
    .option("user", DB_USER) \
    .option("password", DB_PASSWORD) \
    .option("driver", DB_DRIVER) \
    .mode("append") \
    .save()


print("Daily summary written to PostgreSQL table: daily_pipeline_summary")


revenue_by_category_df.write \
    .format("jdbc") \
    .option("url", DB_URL) \
    .option("dbtable", "category_revenue_summary") \
    .option("user", DB_USER) \
    .option("password", DB_PASSWORD) \
    .option("driver", DB_DRIVER) \
    .mode("overwrite") \
    .save()

print("Revenue by category written to PostgreSQL table: category_revenue_summary")
