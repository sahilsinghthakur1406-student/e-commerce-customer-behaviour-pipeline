# import pandas as pd

# # Path to the orders dataset
# # file_path = "data/archive/olist_orders_dataset.csv"
# file_path = "data/olist_orders_dataset.csv"

# # Read the CSV file
# orders = pd.read_csv(file_path)

# # Display basic information
# print("Dataset loaded successfully!")
# print(f"Total rows: {len(orders)}")
# print()

# # Display first 5 rows
# print(orders.head())

# import os
# import pandas as pd

# # Folder containing all datasets
# DATA_FOLDER = "data"

# # Datasets required for the project
# datasets = [
#     "olist_customers_dataset.csv",
#     "olist_orders_dataset.csv",
#     "olist_order_items_dataset.csv",
#     "olist_products_dataset.csv",
#     "olist_order_payments_dataset.csv"
# ]

# print("Starting data ingestion...\n")

# for dataset in datasets:

#     file_path = os.path.join(DATA_FOLDER, dataset)

#     df = pd.read_csv(file_path)

#     print(f"{dataset}")
#     print(f"Rows: {len(df)}")
#     print(f"Columns: {len(df.columns)}")
#     print("-" * 40)

# print("\nAll datasets loaded successfully!")

import json
import os
import pandas as pd
from kafka import KafkaProducer

# Kafka producer
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

DATA_FOLDER = "data"

datasets = [
    "olist_customers_dataset.csv",
    "olist_orders_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_products_dataset.csv",
    "olist_order_payments_dataset.csv"
]

print("Starting data ingestion...\n")

for dataset in datasets:

    file_path = os.path.join(DATA_FOLDER, dataset)
    df = pd.read_csv(file_path)

    topic_name = dataset.replace(".csv", "")

    print(f"Sending {dataset} to Kafka topic '{topic_name}'...")

    for _, row in df.iterrows():
        producer.send(topic_name, row.to_dict())

    producer.flush()

    print(f"Finished sending {len(df)} rows.\n")

producer.close()

print("All datasets have been sent to Kafka successfully!")