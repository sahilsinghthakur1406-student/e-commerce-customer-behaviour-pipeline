import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# 1. CREATE SPARK SESSION

spark = (
SparkSession.builder
.appName("Customer Purchase Data Processing")
.master("local[*]")
.config(
"spark.jars",
"/workspace/jars/postgresql-42.7.13.jar"
)
.getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("Spark Session Started Successfully!\n")

# 2. FIND DATASET

BASE_DIR = "/workspace"

DATA_PATH = os.path.join(
BASE_DIR,
"data",
"olist_orders_dataset.csv"
)

# 3. READ ORDERS DATASET

orders = spark.read.csv(
DATA_PATH,
header=True,
inferSchema=True
)
print(f"Original Records : {orders.count()}")

# 4. DATA CLEANING
# Remove duplicate rows

orders = orders.dropDuplicates()

# Remove rows where customer_id is missing

orders = orders.dropna(
subset=["customer_id"]
)
# Keep only delivered orders

orders = orders.filter(
col("order_status") == "delivered"
)
print(f"Cleaned Records  : {orders.count()}")

# 5. DISPLAY SCHEMA

print("\nSchema:")
orders.printSchema()

# 6. DISPLAY SAMPLE DATA

print("\nSample Cleaned Data:")
orders.show(
5,
truncate=False
)

# 7. POSTGRESQL CONNECTION

postgres_url = (
"jdbc:postgresql://postgres_db:5432/customerdb"
)

postgres_properties = {
    "user": os.environ["POSTGRES_USER"],
    "password": os.environ["POSTGRES_PASSWORD"],
    "driver": "org.postgresql.Driver"
}

# 8. WRITE CLEANED DATA TO POSTGRESQL

print("\nWriting cleaned data to PostgreSQL...")

orders.write \
.jdbc(
url=postgres_url,
table="cleaned_orders",
mode="overwrite",
properties=postgres_properties
)

print("Cleaned data successfully written to PostgreSQL!")

# 9. STOP SPARK

spark.stop()
print("\nSpark processing completed successfully!")
