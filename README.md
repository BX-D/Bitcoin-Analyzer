# Real-Time Bitcoin Trend Analyzer

A Lambda Architecture implementation for analyzing Bitcoin market trends using Apache Spark, Kafka, and HDFS.

**GitHub Repository**: [https://github.com/BX-D/Bitcoin-Analyzer](https://github.com/BX-D/Bitcoin-Analyzer)

## Architecture Overview

This project implements a three-layer Lambda Architecture for real-time and historical Bitcoin market analysis:

- **Batch Layer**: Processes historical Bitcoin data using Spark SQL to compute daily aggregations, moving averages, and volatility metrics
- **Speed Layer**: Processes real-time BTC trades from Binance via Kafka using Spark Structured Streaming
- **Serving Layer**: Node.js web dashboard that reads from HDFS via SSH and visualizes both historical and real-time data

```mermaid
graph TD
    A[Historical CSV<br/>14 years BTC] --> B[Batch Layer<br/>Spark SQL]
    B --> C[HDFS batch]

    D[Binance.US WSS<br/>BTC/USD Trades] --> E[Kafka Producer<br/>Node.js]
    E --> F[AWS MSK<br/>Kafka Topic]
    F --> G[Speed Layer<br/>Spark Streaming]
    G --> H[HDFS speed<br/>1-min windows]

    C --> I[Web Dashboard<br/>Express + EJS<br/>SSH Bridge]
    H --> I

    style A fill:#e1f5ff
    style D fill:#e1f5ff
    style B fill:#fff4e1
    style G fill:#fff4e1
    style C fill:#e8f5e9
    style H fill:#e8f5e9
    style I fill:#f3e5f5
    style F fill:#ffe0b2
```

## Live Demo

**Dashboard URL**: http://ec2-52-20-203-80.compute-1.amazonaws.com:3024

## Data Storage Locations

### HDFS Paths (on Hadoop Cluster)
```
Input Data:     /user/boxuanduan/final_project/btcusd_1-min_data.csv
Batch Output:   /user/boxuanduan/final_project/batch_output/
Speed Output:   /user/boxuanduan/final_project/speed_output/
Checkpoint:     /user/boxuanduan/final_project/checkpoint/
```

### Source Code Locations

**Hadoop Cluster** (`ec2-34-230-47-10.compute-1.amazonaws.com`):
```
JAR File:       /home/hadoop/boxuanduan/final_project/target/btc-analyzer-1.0-SNAPSHOT.jar
Webapp Code:    /home/hadoop/boxuanduan/webapp/producer.js
Kafka Config:   /home/hadoop/kafka.client.properties
```

**Webapp Server** (`ec2-52-20-203-80.compute-1.amazonaws.com`):
```
Webapp Code:    /home/ec2-user/boxuanduan/webapp/
Main Server:    /home/ec2-user/boxuanduan/webapp/app.js
Views:          /home/ec2-user/boxuanduan/webapp/views/
SSH Key:        /home/ec2-user/boxuanduan/cluster_key.pem (for HDFS access)
```

**Note**: The webapp server uses a private SSH key to connect to the Hadoop cluster for reading HDFS data. The key is located at `/home/ec2-user/boxuanduan/cluster_key.pem` on the webapp server. You can use this existing key or replace it with your own SSH key file.

## Running the System

### 1. Start Batch Layer (Run Once)

SSH to Hadoop cluster and run:

```bash
export HADOOP_CONF_DIR=/etc/hadoop/conf

spark-submit --class BatchLayer --master local[*] \
  --conf "spark.hadoop.io.compression.codecs=org.apache.hadoop.io.compress.GzipCodec,org.apache.hadoop.io.compress.DefaultCodec,org.apache.hadoop.io.compress.BZip2Codec,org.apache.hadoop.io.compress.SnappyCodec" \
  /home/hadoop/boxuanduan/final_project/target/btc-analyzer-1.0-SNAPSHOT.jar \
  hdfs:///user/boxuanduan/final_project/btcusd_1-min_data.csv \
  hdfs:///user/boxuanduan/final_project/batch_output
```

This processes 14 years of historical data and outputs ~5,084 daily aggregations to HDFS.

### 2. Start Speed Layer (Keep Running)

SSH to Hadoop cluster and run:

```bash
nohup spark-submit --class SpeedLayer --master local[*] \
  --conf "spark.hadoop.io.compression.codecs=org.apache.hadoop.io.compress.GzipCodec,org.apache.hadoop.io.compress.DefaultCodec,org.apache.hadoop.io.compress.BZip2Codec,org.apache.hadoop.io.compress.SnappyCodec" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
  /home/hadoop/boxuanduan/final_project/target/btc-analyzer-1.0-SNAPSHOT.jar \
  hdfs://ip-172-31-91-77.ec2.internal:8020/user/boxuanduan/final_project/speed_output \
  hdfs://ip-172-31-91-77.ec2.internal:8020/user/boxuanduan/final_project/checkpoint \
  /home/hadoop/kafka.client.properties > speed_layer.log 2>&1 &
```

This continuously processes real-time trades from Kafka in 1-minute windows.

### 3. Start Kafka Producer (Keep Running)

SSH to Hadoop cluster and run:

```bash
cd /home/hadoop/boxuanduan/webapp
export KAFKA_PROPS_PATH=/home/hadoop/kafka.client.properties
nohup node producer.js > producer.log 2>&1 &
```

This streams live BTC/USD trades from Binance.US to Kafka topic.

### 4. Start Web Dashboard (Keep Running)

SSH to Webapp server and run:

```bash
cd /home/ec2-user/boxuanduan/webapp
pm2 start app.js --name boxuanduan_app -- 3024 http://ec2-34-230-47-10.compute-1.amazonaws.com:8070/
```

Dashboard accessible at: http://ec2-52-20-203-80.compute-1.amazonaws.com:3024

**IMPORTANT**: Ensure AWS Security Group allows inbound traffic on port 3024:

- Navigate to EC2 → Security Groups
- Edit inbound rules for the webapp server's security group
- Add rule: Custom TCP, Port 3024, Source: 0.0.0.0/0

To verify the webapp is running correctly:

```bash
# Check PM2 status
pm2 list

# View real-time logs
pm2 logs boxuanduan_app

# Test local connectivity
curl http://localhost:3024

# Check if port is listening
netstat -tulpn | grep 3024
```

## Technology Stack

| Component | Technology | Version |
|-----------|------------|---------|
| Processing | Apache Spark | 4.0.1 |
| Language | Scala | 2.13 |
| JVM | Java | 17 |
| Storage | HDFS | 3.x |
| Messaging | AWS MSK (Kafka) | 3.9.1 |
| Web Backend | Node.js + Express | Latest |
| Data Source | Binance.US WebSocket | - |

## Data Metrics

- **Historical Data**: 5,084,680 1-minute candles (2012-2021)
- **Batch Processing**: ~5,084 daily aggregations
- **Real-time Windows**: 1-minute tumbling windows
- **Kafka Topic**: boxuanduan_btc_trades
- **Dashboard Cache**: 60 seconds

## Author

**boxuanduan** - MPCS 53014 Big Data Analytics Final Project
