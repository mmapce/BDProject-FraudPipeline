"""
Central configuration — all locked constants from the submitted proposal.
Change values here only; never hardcode them elsewhere.
"""

import os
from dotenv import load_dotenv

load_dotenv()

# ── Infrastructure ────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
KAFKA_PARTITIONS = 4  # locked: proposal Section IV.B

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "fraud_pipeline")

MONGO_RAW_COLLECTION = "transactions_raw"
MONGO_SCORED_COLLECTION = "transactions_scored"
MONGO_ALERTS_COLLECTION = "alerts"

# ── Spark Streaming ───────────────────────────────────────────────────────────
SPARK_APP_NAME = "FraudRiskPipeline"
SPARK_TRIGGER_INTERVAL = "10 seconds"   # locked: proposal Section IV.C
SPARK_WATERMARK_DELAY = "60 seconds"    # locked: proposal Section IV.C
SPARK_WINDOW_DURATION = "5 minutes"     # locked: proposal Section IV.C
SPARK_WINDOW_SLIDE = "5 minutes"        # tumbling window (slide = duration)
SPARK_CHECKPOINT_DIR = "checkpoints/streaming_job"

# ── Risk Score Formula ────────────────────────────────────────────────────────
# P_score = ALPHA * p_fraud + BETA * amount_normalized + GAMMA * velocity_normalized
ALPHA = 0.6   # fraud probability weight
BETA = 0.2    # normalised amount weight
GAMMA = 0.2   # normalised velocity weight

# ── Priority Thresholds ───────────────────────────────────────────────────────
# locked: proposal Table V
THRESHOLD_MEDIUM = 0.30    # P_score >= 0.30 → Medium
THRESHOLD_HIGH = 0.60      # P_score >= 0.60 → High (enters alerts)
THRESHOLD_CRITICAL = 0.85  # P_score >= 0.85 → Critical

ALERT_PRIORITY_LEVELS = ["High", "Critical"]  # levels that generate alert documents

# ── Reason Code Thresholds ────────────────────────────────────────────────────
# locked: proposal Table VI
REASON_HIGH_MODEL_SCORE_THRESHOLD = 0.70      # p_fraud >= this
REASON_HIGH_AMOUNT_THRESHOLD = 0.80           # amount_normalized >= this
REASON_HIGH_VELOCITY_THRESHOLD = 0.75         # velocity_normalized >= this
REASON_UNUSUAL_HOURS = list(range(0, 6))      # hours [0, 1, 2, 3, 4, 5]

# ── Producer ──────────────────────────────────────────────────────────────────
DEFAULT_PRODUCER_RATE = int(os.getenv("PRODUCER_RATE", "100"))  # events/sec
SESSION_COUNT = 1000   # synthetic session_id = row_index % SESSION_COUNT

# ── Dataset ───────────────────────────────────────────────────────────────────
DATA_RAW_PATH = "data/raw/creditcard.csv"
DATA_TRAIN_PATH = "data/processed/train.parquet"
DATA_TEST_PATH = "data/processed/test.parquet"
MODEL_GBT_PATH = "models/gbt_model"
MODEL_RF_PATH = "models/rf_model"

# ── Demo Model Selection ─────────────────────────────────────────────────────
# GBT was the proposal primary model; RF is the default demo model because the
# measured evaluation metrics were stronger after training. Override with:
# DEMO_MODEL_NAME=gbt or DEMO_MODEL_NAME=rf
DEMO_MODEL_NAME = os.getenv("DEMO_MODEL_NAME", "rf").lower()
MODEL_PATHS = {
    "gbt": MODEL_GBT_PATH,
    "rf": MODEL_RF_PATH,
}

# ── Dashboard ─────────────────────────────────────────────────────────────────
DASHBOARD_HOST = "0.0.0.0"
DASHBOARD_PORT = 8050
DASHBOARD_POLL_INTERVAL_MS = 5000   # 5 seconds between MongoDB polls
