from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("enrich_orders").getOrCreate()

#Reading from bronze parquet files
orders_df = spark.read.parquet("/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/bronze/orders")
products_df = spark.read.parquet("/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/bronze/products")

#Reading raw CSVs
items_df = spark.read.option("header","true").csv("/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/raw/olist_order_items_dataset.csv")
sellers_df = spark.read.option("header","true").csv("/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/raw/olist_sellers_dataset.csv")

reviews_df = spark.read.option("header", True).csv("/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/raw/olist_order_reviews_dataset.csv")
reviews_df.createOrReplaceTempView("reviews_vw")

#Printing schemas to verify data loading
print(f"Orders Schema: {orders_df.printSchema()}")
print(f"Products Schema: {products_df.printSchema()}")
print(f"Items Schema: {items_df.printSchema()}")
print(f"Sellers Schema: {sellers_df.printSchema()}")
print("Reviews schema:"); reviews_df.printSchema()


#Reading translation csv
translation_df = spark.read.option("header","true").csv("/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/raw/product_category_name_translation.csv")
print(f"Translation Schema: {translation_df.printSchema()}")

# Joining translation onto products to replace Portuguese names with English
products_df = products_df.join(translation_df, on="product_category_name", how="left") \
    .drop("product_category_name") \
    .withColumnRenamed("product_category_name_english", "product_category_name_english")

print("Products after translation join schema: ")
products_df.printSchema()
products_df.show(5)


orders_df.createOrReplaceTempView("orders_vw")
items_df.createOrReplaceTempView("items_vw")
products_df.createOrReplaceTempView("products_vw")
sellers_df.createOrReplaceTempView("sellers_vw")

#Verifying all views
print("Registered Views: ")
spark.catalog.listTables()
for table in spark.catalog.listTables():
    print(f" - {table.name}")

enriched_df = spark.sql("""
SELECT
o.order_id,
o.customer_id,
o.order_status,
o.year AS order_year,
o.month AS order_month,
o.order_purchase_timestamp,
o.order_estimated_delivery_date,
o.order_delivered_customer_date,
i.product_id,
p.product_category_name_english,
i.seller_id,
s.seller_state,
CAST(i.price as DOUBLE) AS price,
CAST(i.freight_value as Double) AS freight_value,
CAST(i.price AS DOUBLE) + CAST(i.freight_value AS DOUBLE) AS total_item_revenue,
CAST(r.review_score AS INTEGER) AS review_score
FROM orders_vw o
JOIN items_vw i ON o.order_id = i.order_id
JOIN products_vw p ON i.product_id = p.product_id
LEFT JOIN reviews_vw r ON o.order_id = r.order_id
JOIN sellers_vw s ON i.seller_id = s.seller_id
WHERE o.order_status NOT IN ('canceled','unavailable')
""")

print(f"Enriched row count: {enriched_df.count()}")
enriched_df.printSchema()
enriched_df.show(5)

output_path = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/silver/enriched_orders"
enriched_df.write.mode("overwrite")\
    .partitionBy("order_year", "order_month")\
    .parquet(output_path)











