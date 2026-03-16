import sys
import os

# 1. FIX SYSTEM PATH FIRST (Must be before config imports)
current_path = os.path.abspath(os.path.dirname(__file__))
project_root = os.path.abspath(os.path.join(current_path, '../../'))
if project_root not in sys.path:
    sys.path.append(project_root)

# 2. NOW IMPORT CONFIGS
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from config.spark_config import get_spark_session, get_path

# 3. INITIALIZE SPARK
spark = get_spark_session("customer_rfm")

# Data loading
path = get_path("silver") + "/enriched_orders"
original_df = spark.read.parquet(path)

# Calculate Reference Date for Recency
reference_date = original_df.agg(F.max("order_purchase_timestamp")).collect()[0][0]
print(f"Reference date: {reference_date}")

print(f"Row Count: {original_df.count()}")
original_df.printSchema()

# Calculate RFM Metrics
rfm_df = original_df.groupBy("customer_id") \
    .agg(
    F.datediff(F.lit(reference_date), F.max("order_purchase_timestamp")).alias("recency"),
    F.countDistinct("order_id").alias("frequency"),
    F.sum("total_item_revenue").alias("monetary")
)
print(f"RFM row count: {rfm_df.count()}")
rfm_df.show(10, truncate=False)

# Define Windows for Scoring
window_recency = Window.orderBy(F.asc("recency"))
window_frequency = Window.orderBy(F.desc("frequency"))
window_monetary = Window.orderBy(F.desc("monetary"))

# Apply NTILE to create scores (1-5)
rfm_df = rfm_df \
    .withColumn("R_score", F.ntile(5).over(window_recency)) \
    .withColumn("F_score", F.ntile(5).over(window_frequency)) \
    .withColumn("M_score", F.ntile(5).over(window_monetary))

print(f"Schema after RFM scores: ")
rfm_df.printSchema()

# Calculate Total RFM Score
rfm_df = rfm_df.withColumn("rfm_total_score", F.col("R_score") + F.col("F_score") + F.col("M_score"))

# Customer Segmentation Logic
rfm_df = rfm_df.withColumn("customer_segment",
                           F.when((F.col("R_score") == 5) & (F.col("F_score") >= 4), "Champions")
                           .when((F.col("F_score") >= 4) & (F.col("R_score") >= 3), "Loyal Customers")
                           .when((F.col("R_score") <= 2) & (F.col("F_score") >= 3), "At-Risk")
                           .when((F.col("R_score") == 1) & (F.col("F_score") <= 2), "Lost")
                           .when((F.col("F_score") == 1) & (F.col("R_score") >= 4), "New Customers")
                           .otherwise("Others")
                           )

print("Segment Distribution: ")
rfm_df.groupBy("customer_segment").count().orderBy(F.desc("count")).show(truncate=False)

# Repartition for optimization (Requirement 7.2)
final_df = rfm_df.repartition(6, "customer_segment")
print(f"Number of Partitions: {final_df.rdd.getNumPartitions()}")

# Output to Gold Layer
output_path = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/gold/customer_rfm"
final_df.write.mode("overwrite").parquet(output_path)

print(f"Customer RFM written to {output_path}")