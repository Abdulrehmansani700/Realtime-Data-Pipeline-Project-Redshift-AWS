# ⚡ RealTime Data Pipeline with Kafka & AWS

![Pipeline](https://img.shields.io/badge/Apache_Kafka-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-FF9900?style=for-the-badge&logo=amazonaws&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![S3](https://img.shields.io/badge/Amazon_S3-569A31?style=for-the-badge&logo=amazons3&logoColor=white)
![Athena](https://img.shields.io/badge/Amazon_Athena-8C4FFF?style=for-the-badge&logo=amazon&logoColor=white)

> A production-grade **real-time streaming data pipeline** that ingests events via Apache Kafka on EC2 and delivers them through **S3 → Glue Crawler → AWS Glue → Athena** for serverless SQL analytics.

---

## 🏗️ Architecture

```
CSV File
   │
   ▼
Python (Simulator)
   │
   ▼
┌─────────────────────────────────────┐
│           EC2 Instance              │
│                                     │
│   [Producer] ──► Kafka ──► [Consumer]│
└─────────────────────────────────────┘
                               │
                               ▼
                         S3 Bucket
                               │
                               ▼
                        Glue Crawler
                               │
                               ▼
                          AWS Glue
                               │
                               ▼
                           Athena 🔍
```

---

## 🔄 How It Works

| Step | Component | Description |
|------|-----------|-------------|
| 1️⃣ | **Python + CSV** | Simulates real-time data by reading a CSV file row by row |
| 2️⃣ | **Kafka Producer** | Publishes each record as a message to a Kafka topic on EC2 |
| 3️⃣ | **Kafka Broker** | Buffers and distributes messages with fault tolerance |
| 4️⃣ | **Kafka Consumer** | Reads messages from the topic and writes them to S3 |
| 5️⃣ | **Amazon S3** | Acts as the data lake — stores all streamed records |
| 6️⃣ | **Glue Crawler** | Auto-discovers schema from S3 and registers it in Glue Catalog |
| 7️⃣ | **AWS Glue** | Runs serverless ETL to transform and prepare the data |
| 8️⃣ | **Amazon Athena** | Executes serverless SQL queries directly on S3 data |

---

## 🛠️ Tech Stack

### Infrastructure
- **Apache Kafka** — Distributed event streaming platform
- **AWS EC2** — Cloud virtual machine hosting the Kafka broker
- **Amazon S3** — Scalable object storage / data lake
- **Python 3.x** — Producer and consumer scripts

### AWS Analytics
- **AWS Glue Crawler** — Automatic schema detection
- **AWS Glue** — Serverless ETL jobs
- **Amazon Athena** — Serverless interactive query service
- **Glue Data Catalog** — Centralized metadata repository

---

## 📁 Project Structure

```
realtime-kafka-aws-pipeline/
│
├── producer/
│   └── producer.py          # Reads CSV and publishes to Kafka topic
│
├── consumer/
│   └── consumer.py          # Consumes Kafka messages and writes to S3
│
├── data/
│   └── sample_data.csv      # Sample dataset for simulation
│
├── glue/
│   └── glue_job.py          # AWS Glue ETL transformation script
│
├── requirements.txt         # Python dependencies
└── README.md
```

---

## ✅ Prerequisites

- Python 3.8+
- Java 8+ (required for Kafka)
- AWS Account with appropriate IAM permissions
- AWS CLI configured (`aws configure`)
- An EC2 instance (t2.micro or higher)
- S3 bucket created
- AWS Glue Crawler and job set up

---

## 🚀 Quick Start

### 1. Clone the Repository

```bash
git clone https://github.com/your-username/realtime-kafka-aws-pipeline.git
cd realtime-kafka-aws-pipeline
```

### 2. Install Python Dependencies

```bash
pip install kafka-python boto3 pandas
```

### 3. Set Up Kafka on EC2

```bash
# SSH into your EC2 instance
ssh -i your-key.pem ec2-user@your-ec2-public-ip

# Download and extract Kafka
wget https://downloads.apache.org/kafka/3.6.0/kafka_2.13-3.6.0.tgz
tar -xzf kafka_2.13-3.6.0.tgz
cd kafka_2.13-3.6.0

# Start Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties &

# Start Kafka Broker
bin/kafka-server-start.sh config/server.properties &

# Create a Kafka Topic
bin/kafka-topics.sh --create \
  --topic realtime-data \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

### 4. Configure AWS Credentials

```bash
aws configure
# Enter: AWS Access Key ID, Secret Access Key, Region, Output format
```

### 5. Update S3 Bucket Name

In `consumer/consumer.py`, update your S3 bucket:

```python
S3_BUCKET = "your-s3-bucket-name"
KAFKA_TOPIC = "realtime-data"
BOOTSTRAP_SERVERS = "your-ec2-public-ip:9092"
```

### 6. Run Producer & Consumer

```bash
# Terminal 1 — Start the data producer
python producer/producer.py

# Terminal 2 — Start the consumer (writes to S3)
python consumer/consumer.py
```

### 7. Run Glue Crawler

```bash
# Trigger via AWS CLI
aws glue start-crawler --name realtime-data-crawler

# Check crawler status
aws glue get-crawler --name realtime-data-crawler
```

### 8. Query Data in Athena

```sql
-- Run this in the Athena console
SELECT *
FROM "glue_database"."realtime_data"
LIMIT 10;

-- Example aggregation
SELECT event_type, COUNT(*) AS total_events
FROM "glue_database"."realtime_data"
GROUP BY event_type
ORDER BY total_events DESC;
```

---

## ✨ Key Features

- 🚀 **Low-latency streaming** — Events go from CSV to S3 in near real-time
- 📊 **Serverless analytics** — Query data with Athena SQL, zero server management
- 🔄 **Auto schema detection** — Glue Crawler discovers schemas automatically
- 📦 **Horizontally scalable** — Kafka partitions + AWS managed services scale with load
- 💰 **Cost-efficient** — Pay only for what you query with Athena
- 🔁 **Fault tolerant** — Kafka replication ensures no data loss

---

## 🧩 AWS Services Summary

| Service | Role |
|---------|------|
| **EC2** | Hosts Apache Kafka broker (Zookeeper + Broker) |
| **Amazon S3** | Data lake — stores consumed stream records |
| **Glue Crawler** | Scans S3, infers schema, updates Glue Catalog |
| **AWS Glue** | Serverless ETL — transforms raw events |
| **Amazon Athena** | Serverless SQL engine — queries S3 directly |

---

## 📌 Future Improvements

- [ ] Add Kafka Connect for managed S3 sink connector
- [ ] Implement data partitioning in S3 by date (`year/month/day`)
- [ ] Add AWS Lambda trigger on S3 events
- [ ] Stream monitoring with Amazon CloudWatch
- [ ] Add Docker Compose for local Kafka development

---

## 🙌 Acknowledgements

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [AWS Glue Developer Guide](https://docs.aws.amazon.com/glue/)
- [Amazon Athena User Guide](https://docs.aws.amazon.com/athena/)

---

*Built with ❤️ — Real-Time Data Engineering Project*
