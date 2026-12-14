
## Phase 1

### Step 1: Create Your GitHub Repository Structure

upi-shield/
├── docker-compose.yml               # Spins up Kafka + Kafka UI locally
├── requirements.txt                 # Shared Python libraries
├── 1_data_generator/                # [Member 1] Synthetic UPI + Mule Ring Producer
│   └── upi_producer.py
├── 2_spark_streaming/               # [Member 2] PySpark Sliding Window & Graph Engine
│   └── stream_processor.py
├── 3_ml_model/                      # [Member 3] XGBoost / Isolation Forest Training
│   └── train_model.py
├── 4_storage_airflow/               # [Member 4] Hive DDL & Airflow Retraining DAG
│   ├── hive_tables.sql
│   └── retrain_dag.py
└── 5_dashboard/                     # [Member 4] Live Streamlit + PyVis Network UI
    └── app.py


### Step 2: Spin Up Apache Kafka and neo 4j(docker-compose.yml)

run : docker compose up -d

## Crucial Performance Step: Create Neo4j Graph Constraints
Once logged into http://localhost:7474, paste these 4 lines into the top query bar and click the Play (▶) button. Without unique constraints, Neo4j does slow full-table scans on every incoming Spark batch; with them, graph MERGE upserts run in <5 milliseconds:

CREATE CONSTRAINT account_upi IF NOT EXISTS FOR (a:Account) REQUIRE a.upi_id IS UNIQUE;
CREATE CONSTRAINT device_id IF NOT EXISTS FOR (d:Device) REQUIRE d.device_id IS UNIQUE;
CREATE CONSTRAINT ip_addr IF NOT EXISTS FOR (i:IP) REQUIRE i.ip_address IS UNIQUE;
CREATE CONSTRAINT branch_ifsc IF NOT EXISTS FOR (b:BankBranch) REQUIRE b.ifsc IS UNIQUE;

### Step 3: Install Python Dependencies (requirements.txt)

### Step 4: Build the UPI + Mule Ring Simulator