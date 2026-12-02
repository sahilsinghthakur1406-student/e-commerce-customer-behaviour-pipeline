
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType

# # 1. CREATE SPARK SESSION

# spark = (
# SparkSession.builder
# .appName("Customer Purchase Data Processing")
# .master("local[*]")
# .config(
# "spark.jars",
# "/workspace/jars/postgresql-42.7.13.jar"
# )
# .getOrCreate()
# )

# spark.sparkContext.setLogLevel("ERROR")

# print("Spark Session Started Successfully!\n")

# # 2. FIND DATASET

# BASE_DIR = "/workspace"

# DATA_PATH = os.path.join(
# BASE_DIR,
# "data",
# "olist_orders_dataset.csv"
# )

# # 3. READ ORDERS DATASET

# orders = spark.read.csv(
# DATA_PATH,
# header=True,
# inferSchema=True
# )
# print(f"Original Records : {orders.count()}")

# # 4. DATA CLEANING
# # Remove duplicate rows

# orders = orders.dropDuplicates()

# # Remove rows where customer_id is missing

# orders = orders.dropna(
# subset=["customer_id"]
# )
# # Keep only delivered orders

# orders = orders.filter(
# col("order_status") == "delivered"
# )
# print(f"Cleaned Records  : {orders.count()}")

# # 5. DISPLAY SCHEMA

# print("\nSchema:")
# orders.printSchema()

# # 6. DISPLAY SAMPLE DATA

# print("\nSample Cleaned Data:")
# orders.show(
# 5,
# truncate=False
# )

# # 7. POSTGRESQL CONNECTION

# postgres_url = (
# "jdbc:postgresql://postgres_db:5432/customerdb"
# )

postgres_properties = {
    "user": os.environ["POSTGRES_USER"],
    "password": os.environ["POSTGRES_PASSWORD"],
    "driver": "org.postgresql.Driver"
}

# # 8. WRITE CLEANED DATA TO POSTGRESQL

# print("\nWriting cleaned data to PostgreSQL...")

# orders.write \
# .jdbc(
# url=postgres_url,
# table="cleaned_orders",
# mode="overwrite",
# properties=postgres_properties
# )

# print("Cleaned data successfully written to PostgreSQL!")

# # 9. STOP SPARK

# spark.stop()
# print("\nSpark processing completed successfully!")

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType

# 1. CREATE SPARK SESSION

spark = (
    SparkSession.builder
    .appName("Customer Purchase Batch Processing")
    .master("local[*]")
    .config("spark.jars", "/workspace/jars/postgresql-42.7.13.jar")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\nSpark Batch Processing Started Successfully!\n")


# 2. DEFINE ORDER DATA STRUCTURE

schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("order_status", StringType(), True),
    StructField("order_purchase_timestamp", StringType(), True),
    StructField("order_approved_at", StringType(), True),
    StructField("order_delivered_carrier_date", StringType(), True),
    StructField("order_delivered_customer_date", StringType(), True),
    StructField("order_estimated_delivery_date", StringType(), True)
])


# 3. READ EXISTING MESSAGES FROM KAFKA IN BATCH MODE

print("Reading orders from Kafka...")

kafka_orders = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "olist_orders_dataset")
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

print(f"Total Kafka messages: {kafka_orders.count()}")


# 4. CONVERT KAFKA JSON MESSAGES INTO SPARK DATAFRAME

orders = (
    kafka_orders
    .select(
        from_json(col("value").cast("string"), schema).alias("data")
    )
    .select("data.*")
)

print("Kafka messages successfully converted into order records.")


# 5. DATA CLEANING

orders = orders.filter(
    col("order_id").isNotNull()
)

orders = orders.dropDuplicates(["order_id"])

orders = orders.dropna(
    subset=["customer_id"]
)

orders = orders.filter(
    col("order_status") == "delivered"
)

# Convert purchase timestamp into timestamp format

orders = orders.withColumn(
    "order_purchase_timestamp",
    to_timestamp(col("order_purchase_timestamp"))
)

print(f"Cleaned delivered orders: {orders.count()}")


# 6. DISPLAY SCHEMA AND SAMPLE DATA

print("\nCleaned Data Schema:")
orders.printSchema()

print("\nSample Cleaned Orders:")
orders.show(5, truncate=False)


# 7. POSTGRESQL CONNECTION

postgres_url = "jdbc:postgresql://postgres_db:5432/customerdb"

postgres_properties = {
    "user": os.environ["POSTGRES_USER"],
    "password": os.environ["POSTGRES_PASSWORD"],
    "driver": "org.postgresql.Driver"
}


# 8. SAVE CLEANED DATA TO POSTGRESQL

print("\nWriting cleaned orders to PostgreSQL...")

orders.write.jdbc(
    url=postgres_url,
    table="cleaned_orders",
    mode="overwrite",
    properties=postgres_properties
)

print("Cleaned orders successfully saved to PostgreSQL!")


# 9. STOP SPARK

spark.stop()

print("\nSpark Batch Processing Completed Successfully!")