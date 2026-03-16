from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


spark = SparkSession.builder.appName("seller_performance").getOrCreate()

enriched_order_df_path = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/silver/enriched_orders"
enriched_orders_df = spark.read.parquet(enriched_order_df_path)
print("Enriched orders df schema: ")
enriched_orders_df.printSchema()

delivery_flags_path = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/silver/delivery_flags"
delivery_flags_df = spark.read.parquet(delivery_flags_path)
print("Delivery flags df schema: ")
delivery_flags_df.printSchema()


df_joined = enriched_orders_df.join(delivery_flags_df, on="order_id", how="left")
print("joined df schema: ")
df_joined.printSchema()
df_joined.show(10, truncate=False)

seller_agg_df = df_joined.groupBy("seller_id","seller_state")\
    .agg(
    F.sum(F.col("total_item_revenue")).alias("total_revenue"),
    F.countDistinct(F.col("order_id")).alias("total_orders"),
    F.avg(F.col("review_score")).alias("avg_review_score"),
    F.count(F.when(F.col("flag") == "LATE", 1)).alias("late_delivery_count")
)\
    .withColumn("late_delivery_rate",
                F.col("late_delivery_count")/F.col("total_orders"))
print(f"Seller aggregation row count: {seller_agg_df.count()}")
seller_agg_df.show(10, truncate=False)


window_seller = Window.partitionBy("seller_state") \
    .orderBy(F.desc("total_revenue"))

seller_agg_df = seller_agg_df \
    .withColumn("revenue_rank_in_state",F.dense_rank().over(window_seller))

print("Schema after dense rank: ")
seller_agg_df.printSchema()
seller_agg_df.orderBy("seller_state","revenue_rank_in_state") \
    .select("seller_state","seller_id","total_revenue","revenue_rank_in_state") \
    .show(10, truncate=False)

seller_agg_df.explain(extended=True)

output_path = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/gold/seller_performance"

seller_agg_df.write.mode("overwrite").parquet(output_path)




