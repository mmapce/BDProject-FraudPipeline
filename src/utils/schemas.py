"""
Kafka message schema (for Spark's from_json) and MongoDB document shapes.
Centralised here so producer and consumer stay in sync.
"""

from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType, LongType
)

# Schema of each JSON message the Kafka producer sends.
# All V1-V28 features are already PCA-transformed floats.
KAFKA_MESSAGE_SCHEMA = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("event_timestamp", StringType(), False),   # ISO-8601 string; cast to timestamp in consumer
    StructField("session_id", StringType(), False),
    StructField("amount", DoubleType(), False),
    StructField("hour", IntegerType(), False),             # derived from Time column (0-23)
    StructField("Time", DoubleType(), True),               # raw elapsed seconds
    StructField("V1",  DoubleType(), True),
    StructField("V2",  DoubleType(), True),
    StructField("V3",  DoubleType(), True),
    StructField("V4",  DoubleType(), True),
    StructField("V5",  DoubleType(), True),
    StructField("V6",  DoubleType(), True),
    StructField("V7",  DoubleType(), True),
    StructField("V8",  DoubleType(), True),
    StructField("V9",  DoubleType(), True),
    StructField("V10", DoubleType(), True),
    StructField("V11", DoubleType(), True),
    StructField("V12", DoubleType(), True),
    StructField("V13", DoubleType(), True),
    StructField("V14", DoubleType(), True),
    StructField("V15", DoubleType(), True),
    StructField("V16", DoubleType(), True),
    StructField("V17", DoubleType(), True),
    StructField("V18", DoubleType(), True),
    StructField("V19", DoubleType(), True),
    StructField("V20", DoubleType(), True),
    StructField("V21", DoubleType(), True),
    StructField("V22", DoubleType(), True),
    StructField("V23", DoubleType(), True),
    StructField("V24", DoubleType(), True),
    StructField("V25", DoubleType(), True),
    StructField("V26", DoubleType(), True),
    StructField("V27", DoubleType(), True),
    StructField("V28", DoubleType(), True),
])

# Feature column names passed to VectorAssembler for model training and inference.
# The demo model intentionally uses V1-V28 plus raw Time and raw Amount so the
# offline Spark model and streaming consumer receive the same fields. The
# preprocessing notebook may also create Time_scaled and Amount_scaled for
# analysis or optional experiments, but those columns are not used by the live
# streaming demo model. session_id is only for windowing/demo velocity logic and
# must not be included as a model feature.
FEATURE_COLUMNS = [f"V{i}" for i in range(1, 29)] + ["Time", "Amount"]
