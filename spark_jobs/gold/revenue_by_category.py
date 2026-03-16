from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


spark = SparkSession.builder.appName("revenue_by_category").getOrCreate()

df_path = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/silver/enriched_orders"
df = spark.read.parquet(df_path)

df.cache()

count = df.count()
print(f"DataFrame cached. Row count: {count}")
df.printSchema()

monthly_revenue_df = df.groupBy("product_category_name_english", "order_year","order_month")\
    .agg(
    F.sum("total_item_revenue").alias("monthly_revenue"),
    F.count("order_id").alias("order_count"),
    F.avg("review_score").alias("avg_review_score")
)

print(f"Monthly revenue row count: {monthly_revenue_df.count()}")
monthly_revenue_df.orderBy("product_category_name_english", "order_year", "order_month").show(10, truncate=False)

pivoted_df = monthly_revenue_df.groupBy("product_category_name_english") \
    .pivot("order_year",[2016, 2017, 2018]) \
    .agg(F.sum("monthly_revenue"))

pivoted_df = pivoted_df.withColumnRenamed("2016","monthly_revenue_2016") \
    .withColumnRenamed("2017","monthly_revenue_2017") \
    .withColumnRenamed("2018","monthly_revenue_2018")

print(f"Pivoted row count: {pivoted_df.count()}")
pivoted_df.show(10, truncate=False)

unpivot_df = pivoted_df.selectExpr(
    "product_category_name_english",
    "stack(3, '2016', monthly_revenue_2016, '2017', monthly_revenue_2017, '2018', monthly_revenue_2018) AS (order_year, monthly_revenue)"
)
print(f"Unpivoted row count: {unpivot_df.count()}")
unpivot_df.orderBy("product_category_name_english", "order_year").show(10, truncate=False)


window_cat = Window.partitionBy("product_category_name_english") \
    .orderBy("order_year", "order_month")

window_cat_rows = Window.partitionBy("product_category_name_english") \
    .orderBy("order_year", "order_month") \
    .rowsBetween(-2, Window.currentRow)

monthly_revenue_df = monthly_revenue_df \
    .withColumn("rank_in_category", F.rank().over(window_cat)) \
    .withColumn("prev_month_revenue",F.lag("monthly_revenue", 1).over(window_cat)) \
    .withColumn("revenue_growth_pct",
                ((F.col("monthly_revenue") - F.col("prev_month_revenue")) / F.col("prev_month_revenue")*100)) \
    .withColumn("rolling_3m_average",F.avg("monthly_revenue").over(window_cat_rows))


print("Schema after window functions:")
monthly_revenue_df.printSchema()
monthly_revenue_df.orderBy("product_category_name_english", "order_year", "order_month") \
    .select("product_category_name_english", "order_year", "order_month", "monthly_revenue",
            "rank_in_category", "prev_month_revenue", "revenue_growth_pct", "rolling_3m_average") \
    .show(10, truncate=False)

window_year = Window.partitionBy("order_year") \
    .orderBy(F.desc("monthly_revenue"))
monthly_revenue_df = monthly_revenue_df \
    .withColumn("overall_revenue_rank", F.rank().over(window_year))

monthly_revenue_df.orderBy("order_year","overall_revenue_rank")\
    .select("order_year","product_category_name_english", "monthly_revenue","overall_revenue_rank") \
    .show(10, truncate=False)

parquet_output_path = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/gold/revenue_by_category"
monthly_revenue_df.write.mode("overwrite").parquet(parquet_output_path)

print(f"Revenue by category is written to {parquet_output_path}")

csv_output_path = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/gold/revenue_pivot"
monthly_revenue_df.write.mode("overwrite").option("header","true").csv(csv_output_path)

print(f"Revenue pivot is written to {csv_output_path}")

print("Physical execution plan: ")
monthly_revenue_df.explain(True)


