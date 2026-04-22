# 🚀 Real-Time & Batch ETL Pipeline

## 📌 Overview
This project demonstrates an end-to-end ETL pipeline handling both real-time and batch data processing using Kafka, Spark, Airflow, and AWS S3.

---

## 🏗️ Architecture
![Architecture](architecture/architecture.png)

---

## ⚙️ Tech Stack
- Apache Kafka
- Apache Spark (Batch & Streaming)
- Apache Airflow
- AWS S3
- AWS EC2
- Python

---

## 🔄 Data Flow

### 🔹 Streaming Pipeline
1. Producer sends data to Kafka topic
2. Spark Structured Streaming reads from Kafka
3. Processes data (filtering, aggregation)
4. Writes output to S3 (streaming/)

---

### 🔹 Batch Pipeline
1. Airflow triggers batch job
2. Spark reads raw data from S3
3. Performs ETL transformations
4. Writes processed data to S3 (processed/)

---

## 📁 Project Structure
etl-stream-project/
├── dags/
├── producers/
├── consumers/
├── batch/
├── configs/
├── screenshots/
├── architecture/
├── requirements.txt
└── README.md



---

## ▶️ How to Run

### 1. Start Kafka
(bash)
zookeeper-server-start.sh config/zookeeper.properties
kafka-server-start.sh config/server.properties


### 2. Run Producer
(bash)
python producers/producer.py


### 3. Run Streaming Job
(bash)
python consumers/consumer.py


### 4. Run Airflow
(bash)
airflow standalone



📸 Screenshots
Kafka Producer




Spark Streaming

Airflow DAG

S3 Output



☁️ Deployment
Deployed on AWS EC2
Data stored in AWS S3




✅ Features
Real-time data ingestion using Kafka
Batch processing with PySpark
Workflow orchestration using Airflow
Scalable cloud storage with S3
