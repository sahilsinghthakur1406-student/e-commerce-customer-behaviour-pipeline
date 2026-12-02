import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType


# 1. Create Spark Session
spark = (
    SparkSession.builder
    .appName("Kafka Customer Purchase Streaming")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("Spark Streaming Started Successfully!\n")


# 2. Define the schema of Kafka messages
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


# 3. Read data from Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "olist_orders_dataset")
    .option("startingOffsets", "earliest")
    .load()
)


# 4. Convert Kafka value from binary to string
orders = (
    kafka_df
    .selectExpr("CAST(value AS STRING) AS json_value")
    .select(from_json(col("json_value"), schema).alias("data"))
    .select("data.*")
)


# 5. Keep only delivered orders
cleaned_orders = orders.filter(
    col("order_status") == "delivered"
)


# 6. Save processed orders to PostgreSQL

def write_to_postgres(batch_df, batch_id):

    if batch_df.count() > 0:

        (batch_df.write
            .format("jdbc")
            .option("url", "jdbc:postgresql://postgres:5432/customerdb")
            .option("dbtable", "delivered_orders")
            .option("user", os.environ["POSTGRES_USER"])
            .option("password", os.environ["POSTGRES_PASSWORD"])
            .option("driver", "org.postgresql.Driver")
            .mode("append")
            .save()
        )

        print(f"Batch {batch_id} saved to PostgreSQL!")


query = (
    cleaned_orders
    .writeStream
    .outputMode("append")
    .foreachBatch(write_to_postgres)
    .start()
)

print("Kafka -> Spark -> PostgreSQL pipeline is running!")

query.awaitTermination()   

