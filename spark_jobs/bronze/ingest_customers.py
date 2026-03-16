# This file is not an Airflow DAG
# airflow_ignore = True
from pyspark.sql.window import Window
from pyspark import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql import functions as F
from collections import namedtuple

sc = SparkContext.getOrCreate()
spark = SparkSession(sc)

#data loading
path = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/raw/olist_customers_dataset.csv"
raw_rdd = sc.textFile(path)

initial_count = raw_rdd.count()
print(f"Initial RDD count (including header) : {initial_count}")

header = raw_rdd.first()
fields = [f.strip().strip('"').replace(' ', '_') for f in header.split(",")]
Customer = namedtuple("Customer", fields)


parsed_rdd = raw_rdd.filter(lambda line: line != header) \
    .map(lambda line: line.split(",")) \
    .filter(lambda parts: len(parts) > 0 and parts[0].strip() != "") \
    .map(lambda parts: Customer(*parts[:len(fields)]))

filtered_count = parsed_rdd.count()
print(f"Filtered RDD count: {filtered_count}")

#defining the schema
schema = StructType([
    StructField(field_name, StringType(), True) for field_name in fields
])

# Converting the parsed_rdd to a DataFrame
df = spark.createDataFrame(parsed_rdd, schema)

window = Window.partitionBy("customer_unique_id").orderBy("customer_id")
df_final = df.withColumn("customer_state",F.upper(F.col("customer_state"))) \
    .withColumn("_row_num",F.row_number().over(window)) \
    .filter(F.col("_row_num") == 1)  \
    .drop("_row_num")

output_path = "/home/adityaksi301/my_airflow/dags/retailx_retail_pipeline/data/bronze/customers"

df_final.write.mode("overwrite") \
    .parquet(output_path)

print(f"Data successfully written to {output_path}")

