

\# E-Commerce Customer Behaviour Pipeline



\## Project Overview



This project develops a batch-processing data pipeline using the Brazilian Olist e-commerce dataset. Its purpose is to collect, clean, process and store customer purchase data, preparing it for future machine learning applications such as customer behaviour analysis and product recommendations.



\## Technologies Used



\- Python – Data ingestion

\- Apache Kafka – Data transportation

\- Apache Spark – Batch processing and aggregation

\- PostgreSQL – Data storage

\- Docker – Containerized services

\- Git and GitHub – Version control



\## Pipeline Workflow



1\. Python reads the raw CSV datasets and sends records to Kafka.

2\. Spark reads order data from Kafka and cleans and filters the records.

3\. Cleaned orders are stored in PostgreSQL.

4\. Spark aggregates customer order information.

5\. The aggregated results are stored in PostgreSQL for future analysis.



\## Dataset



The project uses the \[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce/data).



Download the required CSV files and place them in the `data/` folder. Dataset files are not included in this repository.



\## Project Structure



```text

aggregation/    Customer order aggregation

architecture/   Architecture diagram

data/           Local dataset files

docker/         Docker configuration

docs/           Project documentation

ingestion/      Python ingestion script

jars/           PostgreSQL JDBC driver

processing/     Spark batch processing

storage/        Storage-related project folder

```



\## Running the Project



Start the Docker services:



```bash

docker compose -f docker/docker-compose.yml up -d

```



Install Python dependencies:



```bash

pip install -r ingestion/requirements.txt

```



Run ingestion:



```bash

python ingestion/ingest.py

```



Run Spark batch processing:



```bash

docker exec spark /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --jars /workspace/jars/postgresql-42.7.13.jar --packages org.apache.spark:spark-sql-kafka-0-10\_2.12:3.5.8 /workspace/processing/process.py

```



Run aggregation:



```bash

docker exec spark /opt/spark/bin/spark-submit --jars /workspace/jars/postgresql-42.7.13.jar /workspace/aggregation/aggregate.py

```



\## Results



The pipeline was successfully tested with:



\- 99,441 order messages read from Kafka.

\- 96,478 cleaned delivered orders stored in PostgreSQL.

\- 96,478 customer aggregation records stored in PostgreSQL.



\*\*Note:\*\* This project focuses on data engineering and preparing data for future machine learning applications. It does not implement a machine learning model.

