import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import count, desc

# 1. Create Spark Session
spark = (
    SparkSession.builder
    .appName("Customer Purchase Aggregation")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("Spark Aggregation Started Successfully!\n")


# 2. PostgreSQL connection
postgres_url = "jdbc:postgresql://postgres_db:5432/customerdb"

postgres_properties = {
    "user": os.environ["POSTGRES_USER"],
    "password": os.environ["POSTGRES_PASSWORD"],
    "driver": "org.postgresql.Driver"
}


# 3. Read cleaned orders from PostgreSQL
orders = (
    spark.read
    .jdbc(
        url=postgres_url,
        table="cleaned_orders",
        properties=postgres_properties
    )
)

print("Cleaned orders loaded from PostgreSQL.")
print(f"Total records: {orders.count()}\n")


# 4. Aggregate orders by customer
customer_orders = (
    orders
    .groupBy("customer_id")
    .agg(
        count("order_id").alias("total_orders")
    )
    .orderBy(desc("total_orders"))
)


# 5. Show the results
print("Top customers by number of orders:\n")

customer_orders.show(10, truncate=False)


# 6. Save aggregation back to PostgreSQL
print("Writing customer aggregation to PostgreSQL...")

customer_orders.write \
    .jdbc(
        url=postgres_url,
        table="customer_order_summary",
        mode="overwrite",
        properties=postgres_properties
    )

print("Customer aggregation successfully written to PostgreSQL!")


# 7. Stop Spark
spark.stop()

print("\nSpark Aggregation Completed Successfully!")