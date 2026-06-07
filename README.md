# Near-Real-Time Financial Transaction Risk Scoring Pipeline

**BDA5011 Big Data & Analytics — Term Project**  
Murat Korkmaz · Süleyman Sarıtaş

---

## Overview

A near-real-time fraud detection pipeline that ingests credit card transactions via Apache Kafka, scores them with a trained GBTClassifier (Spark MLlib), computes a composite risk score, routes high-risk transactions to an alert queue in MongoDB, and visualises the live alert queue in a Plotly Dash dashboard.

Risk score formula: `P_score = 0.6 × p_fraud + 0.2 × amount_normalized + 0.2 × velocity_normalized`

---

## Proof-of-Concept Feature Strategy

The proposal describes scaling `Time` and `Amount`. This project generates
`Time_scaled` and `Amount_scaled` during preprocessing for analysis and optional
experiments, but the live demo Spark MLlib model intentionally uses
`V1`-`V28` plus raw `Time` and raw `Amount`.

This keeps offline model training and streaming inference aligned, because the
Kafka producer sends raw transaction fields. The composite risk score still
computes separate normalized amount and velocity signals for alert
prioritization. This is an intentional proof-of-concept simplification for demo
reliability and code explainability.

---

## Prerequisites

| Tool | Version | Notes |
|------|---------|-------|
| Python | 3.10+ | |
| **Java JDK** | **11+** | **Required by PySpark — install first** |
| Docker Desktop | any | Windows: enable WSL2 backend |
| MongoDB Compass | any | GUI for live demo queries (optional) |

### Install Java 11

**macOS:**
```bash
brew install openjdk@11
echo 'export JAVA_HOME=/opt/homebrew/opt/openjdk@11' >> ~/.zshrc
source ~/.zshrc
java -version  # must show 11.x
```

**Windows:**
1. Download Eclipse Temurin 11 from https://adoptium.net/
2. Run installer, check "Set JAVA_HOME" option
3. Open new terminal: `java -version` must show 11.x

---

## Dataset

1. Download `creditcard.csv` from Kaggle:  
   https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud
2. Place it at: `data/raw/creditcard.csv`

## Dataset Setup

The raw dataset is not committed to GitHub because `creditcard.csv` is larger
than GitHub's normal file limit.

Download the Kaggle Credit Card Fraud Detection dataset manually and place the
file here:

```text
data/raw/creditcard.csv
```

Expected path:

```text
data/raw/creditcard.csv
```

The pipeline expects this exact filename and location.

---

## Installation

```bash
pip install -r requirements.txt
cp .env.example .env   # edit if needed
```

---

## Running the Pipeline

### Step 1: Start infrastructure
```bash
cd docker
docker-compose up -d
docker-compose ps   # all services should show "running"
```

### Step 2: Train models (one-time, ~10-20 min)
```bash
# Repeatable terminal training step:
python scripts/train_models.py

# Alternative for presentation/exploration:
# jupyter notebook notebooks/
# Execute: 01_eda.ipynb → 02_preprocessing.ipynb → 03_model_training.ipynb
```

Before running the streaming consumer, serialized Spark models must exist at
`models/gbt_model` and `models/rf_model`. If those folders are empty, run the
training step first.

### Demo Model Selection

The submitted proposal used GBTClassifier as the primary model and
RandomForest as a baseline. After training, RandomForest achieved stronger
measured AUPRC, fraud F1, and fraud precision on the test split. For live demo
reliability, the default demo model is therefore RF. GBT is still trained and
preserved for proposal traceability.

Select the demo model with `DEMO_MODEL_NAME`:

```bash
DEMO_MODEL_NAME=rf python3 src/streaming/consumer.py
DEMO_MODEL_NAME=gbt python3 src/streaming/consumer.py
```

PowerShell:
```powershell
$env:DEMO_MODEL_NAME="rf"; python src/streaming/consumer.py
```

### Step 3: Start the Kafka producer
```bash
# Slow rate for demo visibility
python src/producer/kafka_producer.py --rate 20

# Fast rate for throughput test
python src/producer/kafka_producer.py --rate 500
```

### Step 4: Start the Spark streaming consumer
```bash
# In a separate terminal
python src/streaming/consumer.py
```

### Step 5: Open the dashboard
```
http://localhost:8050
```

---

## Demo Commands

```bash
# Interactive terminal query (MongoDB data, no GUI needed)
python scripts/demo_query.py

# Reset to clean state (drops MongoDB collections + checkpoints)
python scripts/reset.py
```

---

## Configuration

All tunable parameters live in `src/utils/config.py`:
- Risk formula weights (ALPHA, BETA, GAMMA)
- Priority thresholds
- Reason code thresholds
- Kafka topic, ports, Spark trigger interval

Never hardcode values that are in config.py.

---

## Project Structure

```
Project/
├── docs/               # proposal + submission guidelines
├── data/raw/           # creditcard.csv (not committed)
├── data/processed/     # parquet train/test + EDA plots
├── models/             # serialized Spark PipelineModels
├── notebooks/          # 01_eda, 02_preprocessing, 03_model_training
├── src/
│   ├── producer/       # Kafka producer
│   ├── streaming/      # Spark consumer, risk scoring, reason codes, MongoDB sink
│   ├── dashboard/      # Plotly Dash UI
│   └── utils/          # config.py, schemas.py
├── docker/             # docker-compose.yml
├── scripts/            # reset.py, demo_query.py
└── checkpoints/        # Spark streaming checkpoints (not committed)
```

---

## Architecture

```
CSV Dataset
    │
    ▼
Kafka Producer (configurable rate)
    │ JSON messages, partitioned by session_id
    ▼
Apache Kafka (4 partitions)
    │
    ▼
Spark Structured Streaming (local[*], trigger=10s)
    │  watermark=60s, 5-min tumbling window per session_id
    │  GBTClassifier → P_score = 0.6p + 0.2â + 0.2v̂
    │  Priority: Low/Medium/High/Critical
    │  Reason codes: rule-based
    │
    ├──→ MongoDB: transactions_raw
    ├──→ MongoDB: transactions_scored
    └──→ MongoDB: alerts (High+Critical only)
                          │
                          ▼
               Plotly Dash Dashboard (polls every 5s)
```

---

## Ports

| Service | Port |
|---------|------|
| Kafka | 9092 |
| ZooKeeper | 2181 |
| MongoDB | 27017 |
| Dashboard | 8050 |
