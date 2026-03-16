from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("Delivery_metrics").getOrCreate()

df = spark.read.parquet("/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/silver/enriched_orders")
print(f"Row count: {df.count()}")
print(f"Schema: {df.printSchema()}")
df.show(5)

df = df.withColumn("estimated_delivery_days",
                   F.datediff(F.to_timestamp(F.col("order_estimated_delivery_date")),
                              F.col("order_purchase_timestamp"))) \
    .withColumn("actual_delivery_days",
                F.datediff(F.to_timestamp(F.col("order_delivered_customer_date")),
                           F.col("order_purchase_timestamp"))) \
    .withColumn("delivery_delay_days",
                F.col("actual_delivery_days") - F.col("estimated_delivery_days")) \
    .withColumn("is_late",
                F.col("delivery_delay_days") > 0)

print("Schema after derived columns: ")
df.printSchema()
df.select("order_id", "estimated_delivery_days", "actual_delivery_days", "delivery_delay_days", "is_late").show(5)

df = df.withColumn("delivery_info",
                   F.struct(
                       F.col("estimated_delivery_days").alias("estimated_days"),
                       F.col("actual_delivery_days").alias("actual_days"),
                       F.col("delivery_delay_days").alias("delay_days"),
                       F.col("is_late").alias("is_late")
                   ))

print("Schema after delivery_info struct: ")
df.printSchema()
df.select("order_id", "delivery_info").show(5, truncate=False)

df = df.withColumn("delivery_flags",
                   F.array_compact(F.array(
                       F.when(F.col("is_late") == True, F.lit("LATE")).otherwise(F.lit(None)),
                       F.when(F.col("actual_delivery_days") < 5, F.lit("FAST")).otherwise(F.lit(None)),
                       F.when(F.col("total_item_revenue") > 500, F.lit("HIGH_VALUE")).otherwise(F.lit(None)),
                       F.when(F.col("review_score") <= 2, F.lit("LOW_SCORE")).otherwise(F.lit(None)))))
print("Schema after delivery_flags struct: ")
df.printSchema()
df.select("order_id","is_late", "actual_delivery_days","total_item_revenue", "delivery_flags").show(10, truncate=False)

exploded_flags_df = df.select("order_id","product_category_name_english","order_year","order_month",F.explode("delivery_flags").alias("flag"))

print(f"Exploded flags raw count: {exploded_flags_df.count()}")
exploded_flags_df.show(10, truncate=False)

window_spec = Window.partitionBy("product_category_name_english") \
    .orderBy("order_year","order_month") \
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)

df= df.withColumn("category_cumulative_revenue",
F.sum("total_item_revenue").over(window_spec))

print("Schema after cumulative_revenue: ")
df.printSchema()
df.printSchema()
df.select("order_id","product_category_name_english","order_year","order_month","total_item_revenue","category_cumulative_revenue").show(10, truncate=False)


output_path = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/silver/delivery_metrics"
df.write.mode("overwrite") \
    .partitionBy("order_year","order_month") \
    .parquet(output_path)

print(f"Delivery metrics written to {output_path}")

flags_output_path = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/silver/delivery_flags"
exploded_flags_df.write.mode("overwrite") \
    .partitionBy("order_year","order_month") \
    .parquet(flags_output_path)

print(f"Delivery Flags written to {flags_output_path}")


