# Real-Time Server Monitoring Distributed Pipeline
Using Apache Kafka · Apache Spark · ZeroTier

This project demonstrates a distributed real-time server monitoring system that streams, processes, and analyzes live server metrics using Apache Kafka for data streaming, Apache Spark for window-based aggregation and anomaly detection, and ZeroTier for inter-node connectivity.

## System Overview  
The architecture simulates a **multi-node distributed environment** consisting of four interconnected virtual machines:  

| Role | Responsibility |
|------|----------------|
| **Producer** | Publishes server metric data to Kafka topics |
| **Broker** | Hosts Kafka broker with 4 topics (`topic-cpu`, `topic-mem`, `topic-net`, `topic-disk`) |
| **Consumer 1** | Consumes CPU & Memory data and executes `sparkjob1.py` |
| **Consumer 2** | Consumes Network & Disk data and executes `sparkjob2.py` |

Communication between all nodes occurs through ZeroTier virtual networking, ensuring secure and seamless message exchange.

## Technologies Used
* Apache Kafka (3.7.0 / 3.9.0) – Real-time message broker
* Apache Spark (3.5.3) – Batch processing and window-based anomaly detection
* ZeroTier – Private network overlay for cross-machine communication
* Python 3, PySpark, kafka-python, pandas

## Installation & Setup
#### 🌐 Step 1: Create a [ZeroTier Account](https://my.zerotier.com)

#### 🌐 Step 2: Create a Network [BROKER ONLY]
(For broker only)- create a new network and note its Network ID.

#### 🌐 Step 3: Install ZeroTier (on all 4 machines)
Install ZeroTier on each machine using the following commands:

```bash
sudo apt install zerotier-one
sudo zerotier-cli join <YOUR_NETWORK_ID>
```
Then approve nodes on the [ZeroTier Dashboard](https://my.zerotier.com) and verify connectivity:
```bash
ping <zerotier_ip_of_other_machine>
```

#### 🌐 Step 4: Kafka Installation
```bash
sudo apt update
cd /opt
sudo wget https://downloads.apache.org/kafka/3.7.0/kafka_2.13-3.7.0.tgz
tar -xzf kafka_2.13-3.7.0.tgz
cd kafka_2.13-3.7.0
```

#### 🌐 Step 5: Spark Installation
Create and execute `spark.sh`:
```bash
#!/bin/bash
sudo apt-get update -y && sudo apt-get upgrade -y
sudo apt install scala git -y
wget https://archive.apache.org/dist/spark/spark-3.5.3/spark-3.5.3-bin-hadoop3.tgz
tar xf spark-3.5.3-bin-hadoop3.tgz
sudo mv spark-3.5.3-bin-hadoop3 /opt/spark
echo "export SPARK_HOME=/opt/spark" >> ~/.bashrc
echo "export PATH=\$PATH:\$SPARK_HOME/bin" >> ~/.bashrc
echo "export PYSPARK_PYTHON=/usr/bin/python3" >> ~/.bashrc
source ~/.bashrc
/opt/spark/sbin/start-all.sh
```

To verify:
```bash
jps   # Should list Master and Worker
```

To start/stop spark:
```bash
/opt/spark/sbin/start-all.sh
/opt/spark/sbin/stop-all.sh
```

#### 🌐 Step 6: [BROKER ONLY]
Run these commands to start services:
```bash
bin/zookeeper-server-start.sh config/zookeeper.properties
bin/kafka-server-start.sh config/server.properties
```
Run these next to create topics:
```bash
bin/kafka-topics.sh --create --topic topic-cpu --bootstrap-server localhost:9092
bin/kafka-topics.sh --create --topic topic-mem --bootstrap-server localhost:9092
bin/kafka-topics.sh --create --topic topic-net --bootstrap-server localhost:9092
bin/kafka-topics.sh --create --topic topic-disk --bootstrap-server localhost:9092
```
Then, run these to update configuration:
```bash
listeners=PLAINTEXT://0.0.0.0:9092
advertised.listeners=PLAINTEXT://<broker_zerotier_ip>:9092
```

## Pipeline Execution  
#### Step 1: Data Streaming 
[PRODUCER ONLY]

Install dependencies:
```bash
pip install kafka-python pandas
```
Run `producer.py` to stream data:
```bash
python3 producer.py
```
---

[CONSUMERS ONLY]

Each consumer saves received Kafka data as CSV.
```bash
python3 consumer1.py   # For CPU & Memory
python3 consumer2.py   # For Network & Disk
```

Outputs:
`cpu_data.csv`, `mem_data.csv`, `net_data.csv`, `disk_data.csv`

---

#### Step 2: Spark Jobs
Perform window-based computations (Window = 30s, Slide = 10s).
Run:
```bash
spark-submit sparkjob1.py
spark-submit sparkjob2.py
```
Outputs:
`team_<NO>_CPU_MEM.csv` → CPU & Memory alerts, `team_<NO>_NET_DISK.csv` → Network & Disk alerts

Schemas:
```bash
server_id, window_start, window_end, avg_cpu, avg_mem, alert
server_id, window_start, window_end, max_net_in, max_disk_io, alert
```
All timestamps are in `HH:MM:SS` format and numerical values formatted to 2 decimals.


## Alert Logic Summary

| Consumer | Condition | Alert |
|-----------|------------|--------|
| **CPU + Memory** | avg(cpu) > T AND avg(mem) > T | High CPU + Memory stress |
|  | avg(cpu) > T AND avg(mem) ≤ T | CPU spike suspected |
|  | avg(mem) > T AND avg(cpu) ≤ T | Memory saturation suspected |
| **Network + Disk** | max(net_in) > T AND max(disk_io) > T | Network flood + Disk thrash suspected |
|  | max(net_in) > T AND max(disk_io) ≤ T | Possible DDoS |
|  | max(disk_io) > T AND max(net_in) ≤ T | Disk thrash suspected |



