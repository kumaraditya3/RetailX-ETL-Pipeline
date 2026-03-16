# This file is not an Airflow DAG
# airflow_ignore = True
from pyspark import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql import functions as F
from collections import namedtuple

sc = SparkContext.getOrCreate()
spark = SparkSession(sc)

#data loading
path = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/raw/olist_orders_dataset.csv"
raw_rdd = sc.textFile(path)

initial_count = raw_rdd.count()
print(f"Initial RDD count (including header) : {initial_count}")

header = raw_rdd.first()
fields = [f.strip().strip('"').replace(' ', '_') for f in header.split(",")]
Order = namedtuple("Order", fields)


parsed_rdd = raw_rdd.filter(lambda line: line != header) \
    .map(lambda line: line.split(",")) \
    .filter(lambda parts: len(parts) > 0 and parts[0].strip() != "") \
    .map(lambda parts: Order(*parts[:len(fields)]))

filtered_count = parsed_rdd.count()
print(f"Filtered RDD count: {filtered_count}")

# We map each record to (product_id, 1) then sum them up
item_counts_rdd = parsed_rdd.map(lambda o: (o.order_id, 1)) \
    .reduceByKey(lambda a, b: a+b)

print("Top 10 orders by item Count:")
for row in item_counts_rdd.takeOrdered(10, key=lambda x: -x[1]):
    print(row)

#defining the schema
schema = StructType([
    StructField(field_name, StringType(), True) for field_name in fields
])

# Converting the parsed_rdd to a DataFrame
df = spark.createDataFrame(parsed_rdd, schema)

df_final = df.withColumn("order_purchase_timestamp", F.to_timestamp(F.col("order_purchase_timestamp"),"yyyy-MM-dd HH:mm:ss")) \
    .withColumn("year", F.year(F.col("order_purchase_timestamp"))) \
    .withColumn("month", F.month(F.col("order_purchase_timestamp"))) \
    .filter(F.col("order_status") != "unavailable")

output_path = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/bronze/orders"

df_final.write.mode("overwrite") \
    .partitionBy("year","month")\
    .parquet(output_path)

print(f"Data successfully written to {output_path}")

